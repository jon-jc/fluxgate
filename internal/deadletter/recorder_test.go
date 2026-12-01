package deadletter

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jon-jc/fluxgate/internal/observability"
	"github.com/jon-jc/fluxgate/internal/pubsubx"
	"github.com/jon-jc/fluxgate/internal/store"
	"github.com/jon-jc/fluxgate/internal/telemetry"
)

// fakeStore records what the recorder asks of the index.
type fakeStore struct {
	mu         sync.Mutex
	recorded   []store.DeadLetter
	seen       map[string]bool
	recordErr  error
	reconciles int
	// reconcile answers one reconciliation pass.
	reconcile func(pass int) (checked, resolved int64, err error)
	// reports are the statuses the recorder reported, in order.
	reports   []bool
	reportErr error
}

func (f *fakeStore) ReportDeadLetterIndex(_ context.Context, receiving bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reports = append(f.reports, receiving)
	return f.reportErr
}

func (f *fakeStore) reported() []bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]bool(nil), f.reports...)
}

func (f *fakeStore) RecordDeadLetter(_ context.Context, d *store.DeadLetter) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.recordErr != nil {
		return false, f.recordErr
	}
	if f.seen == nil {
		f.seen = make(map[string]bool)
	}
	if f.seen[d.ID] {
		return false, nil
	}
	f.seen[d.ID] = true
	f.recorded = append(f.recorded, *d)
	return true, nil
}

func (f *fakeStore) ReconcileDeadLetters(_ context.Context, limit int) (checked, resolved int64, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reconciles++
	if limit <= 0 {
		return 0, 0, errors.New("limit must be positive")
	}
	if f.reconcile != nil {
		return f.reconcile(f.reconciles)
	}
	return 0, 0, nil
}

func (f *fakeStore) snapshot() []store.DeadLetter {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]store.DeadLetter(nil), f.recorded...)
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newRecorder(t *testing.T, s Store, metrics *observability.Metrics) *Recorder {
	t.Helper()
	r, err := New(Options{
		Store:             s,
		WindowSize:        time.Minute,
		ReconcileInterval: 5 * time.Millisecond,
		RetryMin:          time.Millisecond,
		RetryMax:          4 * time.Millisecond,
		ReceiveSettle:     20 * time.Millisecond,
		Metrics:           metrics,
		Logger:            quiet(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

// counter reads one series of a counter family, by its reason label when one
// is given.
func counter(t *testing.T, m *observability.Metrics, name, reason string) float64 {
	t.Helper()
	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.Metric {
			if reason == "" {
				return metric.GetCounter().GetValue()
			}
			for _, label := range metric.Label {
				if label.GetName() == "reason" && label.GetValue() == reason {
					return metric.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

func TestNewRequiresAStoreAndAWindow(t *testing.T) {
	if _, err := New(Options{WindowSize: time.Minute}); err == nil {
		t.Error("a recorder without a store was accepted")
	}
	if _, err := New(Options{Store: &fakeStore{}}); err == nil {
		t.Error("a recorder without a window size was accepted; it could not name the windows a batch feeds")
	}
}

func TestHandleIndexesOnceAndCountsByReason(t *testing.T) {
	s := &fakeStore{}
	metrics := observability.NewMetrics("deadletter-test")
	r := newRecorder(t, s, metrics)
	ctx := context.Background()

	readable := forwarded(encode(t, "acme", "batch-1", point("m", telemetry.KindGauge, 1, 0)), nil)
	unreadable := forwarded([]byte("garbage"), map[string]string{pubsubx.AttrTenantID: "acme"})
	unreadable.ID = "43"

	for _, m := range []pubsubx.RawMessage{readable, unreadable, readable} {
		if err := r.Handle(ctx, m); err != nil {
			t.Fatalf("Handle: %v", err)
		}
	}

	recorded := s.snapshot()
	if len(recorded) != 2 {
		t.Fatalf("indexed %d dead letters from two messages and a redelivery, want 2", len(recorded))
	}
	if recorded[0].Reason != store.DeadLetterDeliveryExhausted || recorded[0].BatchID != "batch-1" ||
		recorded[1].Reason != store.DeadLetterInvalidEnvelope || recorded[1].TenantID != "acme" {
		t.Errorf("recorded %+v", recorded)
	}
	// The redelivery is acknowledged without being counted again.
	if got := counter(t, metrics, "fluxgate_deadletter_indexed_total", store.DeadLetterDeliveryExhausted); got != 1 {
		t.Errorf("counted %v readable dead letters, want 1", got)
	}
	if got := counter(t, metrics, "fluxgate_deadletter_indexed_total", store.DeadLetterInvalidEnvelope); got != 1 {
		t.Errorf("counted %v unreadable dead letters, want 1", got)
	}
}

func TestHandleLeavesTheMessageQueuedWhenTheIndexCannotBeWritten(t *testing.T) {
	down := errors.New("database is down")
	s := &fakeStore{recordErr: down}
	metrics := observability.NewMetrics("deadletter-test")
	r := newRecorder(t, s, metrics)

	// Returning the error is what hands the message back to the broker.
	// Acknowledging it here would lose the only record that it ever failed.
	err := r.Handle(context.Background(), forwarded([]byte("garbage"), nil))
	if !errors.Is(err, down) {
		t.Fatalf("Handle = %v, want the storage error", err)
	}
	if got := counter(t, metrics, "fluxgate_deadletter_indexed_total", store.DeadLetterInvalidEnvelope); got != 0 {
		t.Errorf("counted %v dead letters that were never stored", got)
	}
}

func TestHandleStampsAMessageWithNoPublishTime(t *testing.T) {
	s := &fakeStore{}
	r := newRecorder(t, s, nil)
	before := time.Now()

	if err := r.Handle(context.Background(), pubsubx.RawMessage{ID: "1", Data: []byte("x")}); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	recorded := s.snapshot()
	if len(recorded) != 1 || recorded[0].DeadLetteredAt.Before(before.Add(-time.Second)) {
		t.Fatalf("recorded %+v, want the arrival time as its dead-letter time", recorded)
	}
}

// flakySource fails to receive a set number of times, then delivers its
// messages and waits for cancellation, as a real subscription would.
type flakySource struct {
	mu       sync.Mutex
	failures int
	calls    int
	messages []pubsubx.RawMessage
	handled  chan struct{}
}

func (f *flakySource) Receive(ctx context.Context, handle pubsubx.RawHandler) error {
	f.mu.Lock()
	f.calls++
	failing := f.calls <= f.failures
	f.mu.Unlock()
	if failing {
		return errors.New("subscription not found")
	}
	for _, m := range f.messages {
		// A failed handler is not retried here; the broker would redeliver.
		_ = handle(ctx, m)
	}
	close(f.handled)
	<-ctx.Done()
	return nil
}

func TestRunRetriesAMissingSubscriptionAndNeverFails(t *testing.T) {
	s := &fakeStore{}
	r := newRecorder(t, s, nil)
	source := &flakySource{
		failures: 3,
		messages: []pubsubx.RawMessage{forwarded([]byte("garbage"), nil)},
		handled:  make(chan struct{}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx, source) }()

	select {
	case <-source.handled:
	case <-time.After(5 * time.Second):
		t.Fatal("the recorder gave up on a subscription that was missing at first")
	}
	if recorded := s.snapshot(); len(recorded) != 1 {
		t.Errorf("indexed %d dead letters once receiving worked, want 1", len(recorded))
	}

	cancel()
	select {
	case err := <-done:
		// The aggregator stops every component when one returns an error.
		if err != nil {
			t.Errorf("Run = %v; the index must never take the pipeline down", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	if source.calls != 4 {
		t.Errorf("receive was attempted %d times, want 3 failures and the one that worked", source.calls)
	}
}

func TestRunKeepsReconcilingThroughFailures(t *testing.T) {
	metrics := observability.NewMetrics("deadletter-test")
	passes := make(chan int, 64)
	s := &fakeStore{reconcile: func(pass int) (int64, int64, error) {
		select {
		case passes <- pass:
		default:
		}
		switch pass {
		case 1:
			return 0, 0, errors.New("database is down")
		case 2:
			return 5, 2, nil
		default:
			return 3, 0, nil
		}
	}}
	r := newRecorder(t, s, metrics)
	source := &flakySource{handled: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx, source) }()

	deadline := time.After(5 * time.Second)
	for seen := 0; seen < 3; {
		select {
		case <-passes:
			seen++
		case <-deadline:
			t.Fatal("reconciliation stopped after a failed pass")
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Errorf("Run = %v, want nil", err)
	}

	if got := counter(t, metrics, "fluxgate_deadletter_resolved_total", ""); got != 2 {
		t.Errorf("counted %v resolved dead letters, want the 2 the second pass reported", got)
	}
}

// brokenSource never manages to receive. Like a subscription that does not
// exist, each attempt takes a moment to fail rather than failing at once.
type brokenSource struct{}

func (brokenSource) Receive(ctx context.Context, _ pubsubx.RawHandler) error {
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Millisecond):
	}
	return errors.New("subscription not found")
}

func TestRunReportsReadingOnlyWhileItIsReading(t *testing.T) {
	// wait runs a recorder with the given settle time until its reports
	// satisfy done.
	wait := func(t *testing.T, source Source, s *fakeStore, settle time.Duration, done func([]bool) bool) []bool {
		t.Helper()
		r, err := New(Options{
			Store:             s,
			WindowSize:        time.Minute,
			ReconcileInterval: 2 * time.Millisecond,
			RetryMin:          time.Millisecond,
			RetryMax:          2 * time.Millisecond,
			ReceiveSettle:     settle,
			Logger:            quiet(),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		finished := make(chan error, 1)
		go func() { finished <- r.Run(ctx, source) }()
		defer func() {
			cancel()
			<-finished
		}()

		deadline := time.Now().Add(10 * time.Second)
		for {
			if reports := s.reported(); done(reports) {
				return reports
			}
			if time.Now().After(deadline) {
				t.Fatalf("reports never satisfied the condition: %v", s.reported())
			}
			time.Sleep(2 * time.Millisecond)
		}
	}

	// A subscription that cannot be opened is retried every few milliseconds
	// here, and each attempt spends most of its life in Receive. Sampled at
	// random the recorder is usually "receiving", yet no attempt lasts
	// anywhere near the settle time, so none may be reported as reading: an
	// index that has never read a message would be vouching for an empty queue.
	broken := &fakeStore{}
	reports := wait(t, brokenSource{}, broken, time.Minute, func(r []bool) bool { return len(r) >= 40 })
	for i, receiving := range reports {
		if receiving {
			t.Fatalf("report %d of %d said the index was reading a queue it cannot open", i, len(reports))
		}
	}

	// One that stays open is reported as reading once it has settled, and a
	// failure to write a report does not stop the next.
	working := &fakeStore{reportErr: errors.New("database is down")}
	reports = wait(t, &flakySource{handled: make(chan struct{})}, working, 20*time.Millisecond, func(r []bool) bool {
		return len(r) >= 3 && r[len(r)-1]
	})
	if !reports[len(reports)-1] {
		t.Fatalf("a recorder that is receiving never reported it: %v", reports)
	}
}
