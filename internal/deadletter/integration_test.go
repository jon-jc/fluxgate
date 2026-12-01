package deadletter_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	pubsub "cloud.google.com/go/pubsub/v2"

	"github.com/jon-jc/fluxgate/internal/aggregate"
	"github.com/jon-jc/fluxgate/internal/deadletter"
	"github.com/jon-jc/fluxgate/internal/pubsubx"
	"github.com/jon-jc/fluxgate/internal/store"
	"github.com/jon-jc/fluxgate/internal/telemetry"
)

// This test runs the whole path against a real emulator and a real Postgres:
// the broker gives up on two messages and forwards them, the recorder reads
// its own subscription on the dead-letter topic, and the index says what each
// one was. It is skipped unless both are configured.
//
//	docker compose -f deploy/docker-compose.yml up -d pubsub postgres
//	PUBSUB_EMULATOR_HOST=localhost:8681 \
//	TEST_DATABASE_URL=postgres://fluxgate:fluxgate@localhost:5442/fluxgate?sslmode=disable \
//	  go test ./internal/deadletter/...
func TestDeadLettersReachTheIndexAndResolveWhenTheirDataCommits(t *testing.T) {
	host, dsn := os.Getenv(pubsubx.EmulatorEnvVar), os.Getenv("TEST_DATABASE_URL")
	if host == "" || dsn == "" {
		t.Skipf("set %s and TEST_DATABASE_URL to run the dead-letter integration test", pubsubx.EmulatorEnvVar)
	}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	db, err := store.Open(ctx, store.Config{DSN: dsn, MaxConns: 4}, quiet)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(db.Close)
	if migrateErr := db.Migrate(ctx); migrateErr != nil {
		t.Fatalf("migrate: %v", migrateErr)
	}

	const projectID = "fluxgate-test"
	client, err := pubsubx.NewClient(ctx, pubsubx.Config{ProjectID: projectID, EmulatorHost: host})
	if err != nil {
		t.Fatalf("connect to the emulator at %s: %v", host, err)
	}
	t.Cleanup(func() { _ = client.Close() })

	unique := strconv.FormatInt(time.Now().UnixNano(), 36)
	tenant := "t-" + unique
	t.Cleanup(func() {
		cleanup, cancelCleanup := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelCleanup()
		_, _ = db.Pool().Exec(cleanup, `DELETE FROM dead_letters WHERE tenant_id = $1`, tenant)
	})

	// The production topology, under names of this test's own.
	topo := pubsubx.DefaultTopology(projectID, "raw-"+unique, "dlq-"+unique, "work-"+unique, "index-"+unique)
	if ensureErr := pubsubx.Ensure(ctx, client, topo, quiet); ensureErr != nil {
		t.Fatalf("provision topology: %v", ensureErr)
	}

	// One message no consumer could decode, and one that is perfectly valid.
	window := time.Now().UTC().Truncate(time.Minute).Add(-10 * time.Minute)
	batch := telemetry.Batch{
		ID: "batch-" + unique, TenantID: tenant, ReceivedAt: time.Now().UTC().Truncate(time.Microsecond),
		Points: []telemetry.Point{
			{Metric: "dlq.check", Kind: telemetry.KindCounter, Value: 2, Timestamp: window},
			{Metric: "dlq.check", Kind: telemetry.KindCounter, Value: 3, Timestamp: window.Add(time.Minute)},
		},
	}
	envelope := pubsubx.NewEnvelope(batch)
	valid, err := envelope.Encode()
	if err != nil {
		t.Fatalf("encode envelope: %v", err)
	}
	publisher := client.Publisher("raw-" + unique)
	defer publisher.Stop()
	for _, msg := range []*pubsub.Message{
		{Data: []byte(`{"schema_version":"99"}`), Attributes: map[string]string{
			pubsubx.AttrTenantID: tenant, pubsubx.AttrBatchID: "poison-" + unique, pubsubx.AttrRequestID: "req-poison",
		}},
		{Data: valid, Attributes: envelope.Attributes("req-valid", time.Now())},
	} {
		if _, publishErr := publisher.Publish(ctx, msg).Get(ctx); publishErr != nil {
			t.Fatalf("publish: %v", publishErr)
		}
	}

	// A consumer that can commit nothing: the undecodable message is rejected
	// before the handler, and the valid one fails as it would with the
	// database down. The broker tries each five times and forwards it.
	working, err := pubsubx.NewSubscriber(client,
		func(context.Context, pubsubx.Delivery) error { return errors.New("storage is unavailable") },
		pubsubx.SubscriberOptions{Subscription: "work-" + unique, Logger: quiet})
	if err != nil {
		t.Fatalf("build subscriber: %v", err)
	}
	go func() { _ = working.Run(ctx) }()

	source, err := pubsubx.NewRawSubscriber(client, "index-"+unique, 4)
	if err != nil {
		t.Fatalf("build raw subscriber: %v", err)
	}
	recorder, err := deadletter.New(deadletter.Options{
		Store:             db,
		WindowSize:        time.Minute,
		ReconcileInterval: 200 * time.Millisecond,
		ReceiveSettle:     300 * time.Millisecond,
		Logger:            quiet,
	})
	if err != nil {
		t.Fatalf("build recorder: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- recorder.Run(ctx, source) }()

	list := func() []store.DeadLetter {
		t.Helper()
		rows, listErr := db.DeadLetters(ctx, tenant, store.DeadLetterFilter{Limit: 10})
		if listErr != nil {
			t.Fatalf("list dead letters: %v", listErr)
		}
		return rows
	}
	eventually := func(what string, timeout time.Duration, condition func() bool) {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for !condition() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	eventually("both dead letters to be indexed", 90*time.Second, func() bool { return len(list()) == 2 })

	byReason := make(map[string]store.DeadLetter)
	for _, d := range list() {
		byReason[d.Reason] = d
	}
	poison, exhausted := byReason[store.DeadLetterInvalidEnvelope], byReason[store.DeadLetterDeliveryExhausted]
	if poison.ID == "" || exhausted.ID == "" {
		t.Fatalf("indexed reasons %v, want one unreadable and one exhausted", byReason)
	}

	// What the broker says about each forwarding is carried through.
	for name, d := range map[string]store.DeadLetter{"unreadable": poison, "exhausted": exhausted} {
		if d.DeliveryAttempts != 5 {
			t.Errorf("%s: %d delivery attempts, want the 5 the subscription allows", name, d.DeliveryAttempts)
		}
		if d.SourceSubscription != "work-"+unique {
			t.Errorf("%s: forwarded from %q, want the working subscription", name, d.SourceSubscription)
		}
		if d.PublishedAt.IsZero() || d.PublishedAt.After(d.DeadLetteredAt) {
			t.Errorf("%s: published %s, dead-lettered %s", name, d.PublishedAt, d.DeadLetteredAt)
		}
	}
	if poison.BatchID != "poison-"+unique || poison.RequestID != "req-poison" || poison.WindowCount != 0 || poison.Resolved() {
		t.Errorf("unreadable dead letter = %+v", poison)
	}
	if exhausted.BatchID != batch.ID || exhausted.RequestID != "req-valid" || exhausted.PointCount != 2 ||
		exhausted.WindowCount != 2 || exhausted.Resolved() || !exhausted.ReceivedAt.Equal(batch.ReceivedAt) {
		t.Errorf("exhausted dead letter = %+v", exhausted)
	}
	detail, found, err := db.DeadLetter(ctx, tenant, poison.ID)
	if err != nil || !found || detail.RawPreview != `{"schema_version":"99"}` {
		t.Errorf("unreadable detail: found=%v err=%v preview=%q", found, err, detail.RawPreview)
	}

	// Having read the queue, the index says so.
	eventually("the index to report that it is reading the queue", 15*time.Second, func() bool {
		summary, summaryErr := db.DeadLetterSummary(ctx, tenant)
		if summaryErr != nil {
			t.Fatalf("summary: %v", summaryErr)
		}
		return time.Since(summary.CheckedAt) < 10*time.Second
	})

	// The batch is replayed and commits, as it would once the cause is fixed.
	// The recorder notices from the ledger alone; nothing tells it.
	for _, start := range []time.Time{window, window.Add(time.Minute)} {
		acc := aggregate.NewAccumulator(telemetry.KindCounter)
		acc.Observe(1, start.UnixNano())
		rollup := aggregate.Rollup{
			Window: aggregate.Window{Start: start, End: start.Add(time.Minute)},
			Key: aggregate.SeriesKey{
				TenantID: tenant, Metric: "dlq.check", Kind: telemetry.KindCounter,
				LabelHash: aggregate.HashLabels(nil),
			},
			Acc: acc,
		}
		contribution := store.Contribution{BatchID: batch.ID, TenantID: tenant, WindowStart: start}
		if flushErr := db.Flush(ctx, []aggregate.Rollup{rollup}, []store.Contribution{contribution}); flushErr != nil {
			t.Fatalf("commit the replayed batch: %v", flushErr)
		}
	}
	eventually("the replayed dead letter to resolve", 15*time.Second, func() bool {
		d, _, readErr := db.DeadLetter(ctx, tenant, exhausted.ID)
		if readErr != nil {
			t.Fatalf("read dead letter: %v", readErr)
		}
		return d.Resolved() && d.CommittedCount == 2
	})
	if d, _, _ := db.DeadLetter(ctx, tenant, poison.ID); d.Resolved() {
		t.Error("the unreadable dead letter resolved; nothing could have committed it")
	}

	cancel()
	if err := <-done; err != nil {
		t.Errorf("Run = %v, want nil", err)
	}
}

// TestRecorderSurvivesASubscriptionThatDoesNotExist is the deployment-order
// hazard: a new aggregator starts before Terraform has created its index
// subscription. Receiving fails for real here, rather than in a fake.
func TestRecorderSurvivesASubscriptionThatDoesNotExist(t *testing.T) {
	host := os.Getenv(pubsubx.EmulatorEnvVar)
	if host == "" {
		t.Skipf("set %s to run the dead-letter integration tests", pubsubx.EmulatorEnvVar)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := pubsubx.NewClient(ctx, pubsubx.Config{ProjectID: "fluxgate-test", EmulatorHost: host})
	if err != nil {
		t.Fatalf("connect to the emulator: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	source, err := pubsubx.NewRawSubscriber(client, "never-created-"+strconv.FormatInt(time.Now().UnixNano(), 36), 4)
	if err != nil {
		t.Fatal(err)
	}
	// Receiving from it fails outright rather than waiting for it to appear.
	receiveCtx, cancelReceive := context.WithTimeout(ctx, 15*time.Second)
	defer cancelReceive()
	if receiveErr := source.Receive(receiveCtx, func(context.Context, pubsubx.RawMessage) error { return nil }); receiveErr == nil {
		t.Fatal("receiving from a subscription that does not exist returned nil; the recorder could not tell it was not reading")
	}

	status := &statusStore{}
	recorder, err := deadletter.New(deadletter.Options{
		Store:             status,
		WindowSize:        time.Minute,
		ReconcileInterval: 50 * time.Millisecond,
		RetryMin:          50 * time.Millisecond,
		RetryMax:          200 * time.Millisecond,
		ReceiveSettle:     3 * time.Second,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- recorder.Run(runCtx, source) }()

	time.Sleep(2 * time.Second)
	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run = %v; a missing subscription must not stop the aggregator", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
	reports, receiving := status.reports.Load(), status.receiving.Load()
	if reports == 0 {
		t.Fatal("the recorder reported nothing while it could not receive")
	}
	if receiving != 0 {
		t.Errorf("%d of %d reports said the index was reading a subscription that does not exist", receiving, reports)
	}
}

// statusStore records only what the recorder reports about itself.
type statusStore struct {
	reports, receiving atomic.Int64
}

func (s *statusStore) RecordDeadLetter(context.Context, *store.DeadLetter) (bool, error) {
	return true, nil
}

func (s *statusStore) ReconcileDeadLetters(context.Context, int) (checked, resolved int64, err error) {
	return 0, 0, nil
}

func (s *statusStore) ReportDeadLetterIndex(_ context.Context, receiving bool) error {
	s.reports.Add(1)
	if receiving {
		s.receiving.Add(1)
	}
	return nil
}
