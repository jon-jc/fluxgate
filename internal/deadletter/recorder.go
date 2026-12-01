package deadletter

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jon-jc/fluxgate/internal/observability"
	"github.com/jon-jc/fluxgate/internal/pubsubx"
	"github.com/jon-jc/fluxgate/internal/store"
)

// Store is the persistence the recorder needs.
type Store interface {
	// RecordDeadLetter indexes one dead letter and reports whether it was new.
	RecordDeadLetter(ctx context.Context, d *store.DeadLetter) (bool, error)
	// ReconcileDeadLetters compares open dead letters with the delivery
	// ledger and reports how many it checked and how many are now committed.
	ReconcileDeadLetters(ctx context.Context, limit int) (checked, resolved int64, err error)
	// ReportDeadLetterIndex records that the index is running, and whether it
	// is reading the queue.
	ReportDeadLetterIndex(ctx context.Context, receiving bool) error
}

// Source delivers dead-lettered messages.
//
// Receive runs handle for each message until ctx is cancelled, acknowledging
// a message when handle returns nil. It returns early only when it cannot
// receive at all.
type Source interface {
	Receive(ctx context.Context, handle pubsubx.RawHandler) error
}

// Options configures a Recorder.
type Options struct {
	// Store holds the index.
	Store Store
	// WindowSize is the aggregation window, so the windows a batch feeds are
	// named exactly as the delivery ledger names them.
	WindowSize time.Duration
	// ReconcileInterval is how often open dead letters are compared with the
	// ledger, and ReconcileBatch how many each pass compares.
	ReconcileInterval time.Duration
	ReconcileBatch    int
	// RetryMin and RetryMax bound the wait before receiving is retried after
	// it stops.
	RetryMin time.Duration
	RetryMax time.Duration
	// ReceiveSettle is how long receiving must have run without stopping
	// before the index reports that it is reading the queue. A subscription
	// that does not exist fails within moments of being opened, and those
	// moments must not be reported as reading it.
	ReceiveSettle time.Duration
	// StorageTimeout bounds each write to the index.
	StorageTimeout time.Duration
	// Metrics counts what is indexed and resolved. Optional.
	Metrics *observability.Metrics
	// Logger receives lifecycle events.
	Logger *slog.Logger
}

func (o *Options) applyDefaults() {
	if o.ReconcileInterval <= 0 {
		o.ReconcileInterval = 15 * time.Second
	}
	if o.ReconcileBatch <= 0 {
		o.ReconcileBatch = 2000
	}
	if o.RetryMin <= 0 {
		o.RetryMin = 5 * time.Second
	}
	if o.RetryMax < o.RetryMin {
		o.RetryMax = max(o.RetryMin, 5*time.Minute)
	}
	if o.ReceiveSettle <= 0 {
		o.ReceiveSettle = 5 * time.Second
	}
	if o.StorageTimeout <= 0 {
		o.StorageTimeout = 10 * time.Second
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
}

// Recorder indexes dead letters and keeps the index in step with the ledger.
type Recorder struct {
	store             Store
	windowSize        time.Duration
	reconcileInterval time.Duration
	reconcileBatch    int
	retryMin          time.Duration
	retryMax          time.Duration
	receiveSettle     time.Duration
	storageTimeout    time.Duration
	metrics           *observability.Metrics
	log               *slog.Logger

	// receivingSince is when the current attempt to receive began, in Unix
	// nanoseconds, or zero while there is none.
	receivingSince atomic.Int64
}

// New returns a Recorder.
func New(opts Options) (*Recorder, error) {
	switch {
	case opts.Store == nil:
		return nil, errors.New("deadletter: store is required")
	case opts.WindowSize <= 0:
		return nil, errors.New("deadletter: window size must be positive")
	}
	opts.applyDefaults()

	return &Recorder{
		store:             opts.Store,
		windowSize:        opts.WindowSize,
		reconcileInterval: opts.ReconcileInterval,
		reconcileBatch:    opts.ReconcileBatch,
		retryMin:          opts.RetryMin,
		retryMax:          opts.RetryMax,
		receiveSettle:     opts.ReceiveSettle,
		storageTimeout:    opts.StorageTimeout,
		metrics:           opts.Metrics,
		log:               opts.Logger,
	}, nil
}

// Handle indexes one dead-lettered message. It satisfies pubsubx.RawHandler:
// nil acknowledges the message, and an error leaves it with the broker to be
// delivered again, which is how an index that cannot be written catches up
// once it can.
func (r *Recorder) Handle(ctx context.Context, m pubsubx.RawMessage) error {
	if m.PublishTime.IsZero() {
		// The broker always stamps one. Without it there is no time to order
		// or expire the entry by, so the arrival stands in.
		m.PublishTime = time.Now()
	}
	d := Describe(m, r.windowSize)

	ctx, cancel := context.WithTimeout(ctx, r.storageTimeout)
	defer cancel()
	inserted, err := r.store.RecordDeadLetter(ctx, &d)
	if err != nil {
		r.log.Warn("indexing a dead letter failed; it stays queued for another attempt",
			slog.String("message_id", m.ID), slog.Any("error", err))
		return err
	}
	if !inserted {
		// A redelivery of a message already indexed.
		return nil
	}

	r.metrics.ObserveDeadLetter(d.Reason)
	r.log.Warn("dead letter indexed",
		slog.String("dead_letter_id", d.ID),
		slog.String("message_id", d.MessageID),
		slog.String(observability.KeyTenantID, d.TenantID),
		slog.String("batch_id", d.BatchID),
		slog.String(observability.KeyRequestID, d.RequestID),
		slog.String("reason", d.Reason),
		slog.String("detail", d.Detail),
		slog.Int("delivery_attempts", d.DeliveryAttempts),
		slog.Int("points", d.PointCount),
		slog.Int("bytes", d.PayloadBytes))
	return nil
}

// Run indexes dead letters from source, and keeps the index reconciled with
// the ledger and its status reported, until ctx is cancelled. It returns only
// then, and always nil.
//
// Never failing is the point. The index is a convenience built beside the
// pipeline, and the process it runs in is the pipeline: a subscription that
// does not exist yet, or a grant that has not been applied, must cost the
// index and nothing else. So a source that stops is logged and tried again,
// with a wait that grows to RetryMax.
func (r *Recorder) Run(ctx context.Context, source Source) error {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		r.upkeepLoop(ctx)
	}()

	r.receiveLoop(ctx, source)
	wg.Wait()
	return nil
}

func (r *Recorder) receiveLoop(ctx context.Context, source Source) {
	wait := r.retryMin
	for {
		started := time.Now()
		r.receivingSince.Store(started.UnixNano())
		err := source.Receive(ctx, r.Handle)
		r.receivingSince.Store(0)
		if ctx.Err() != nil {
			return
		}
		// Having received for a while means the earlier trouble was resolved,
		// so this is a new failure and starts the wait over.
		if time.Since(started) > r.retryMax {
			wait = r.retryMin
		}
		r.log.Error("the dead-letter index stopped receiving; the pipeline is unaffected",
			slog.Any("error", err), slog.Duration("retry_in", wait))

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		wait = min(2*wait, r.retryMax)
	}
}

// upkeepLoop reports that the index is alive and reconciles it with the
// ledger, on one timer.
func (r *Recorder) upkeepLoop(ctx context.Context) {
	ticker := time.NewTicker(r.reconcileInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.report(ctx)
			r.reconcile(ctx)
		}
	}
}

// receiving reports whether the index has been reading the queue for long
// enough to say so.
func (r *Recorder) receiving() bool {
	since := r.receivingSince.Load()
	return since != 0 && time.Since(time.Unix(0, since)) >= r.receiveSettle
}

// report records whether the index is reading the queue, so a reader can tell
// an empty index from one that nothing is feeding.
func (r *Recorder) report(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, r.storageTimeout)
	defer cancel()

	if err := r.store.ReportDeadLetterIndex(ctx, r.receiving()); err != nil && ctx.Err() == nil {
		r.log.Warn("reporting the dead-letter index status failed", slog.Any("error", err))
	}
}

// reconcile runs one pass. A failed pass is retried by the next tick.
func (r *Recorder) reconcile(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, r.storageTimeout)
	defer cancel()

	checked, resolved, err := r.store.ReconcileDeadLetters(ctx, r.reconcileBatch)
	if err != nil {
		if ctx.Err() == nil || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			r.log.Warn("reconciling dead letters with the delivery ledger failed", slog.Any("error", err))
		}
		return
	}
	if resolved > 0 {
		r.metrics.ObserveDeadLettersResolved(resolved)
		r.log.Info("dead letters resolved: their data is committed",
			slog.Int64("resolved", resolved), slog.Int64("checked", checked))
	}
}
