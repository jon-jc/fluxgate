package store_test

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jon-jc/fluxgate/internal/aggregate"
	"github.com/jon-jc/fluxgate/internal/store"
	"github.com/jon-jc/fluxgate/internal/telemetry"
)

// reconcileAll is large enough that a pass covers every open dead letter in a
// database other tests share.
const reconcileAll = 100_000

// deadLetter builds a readable dead letter for a batch feeding the windows at
// base plus each offset.
func deadLetter(tenant, id, batchID string, at time.Time, offsets ...time.Duration) *store.DeadLetter {
	windows := make([]time.Time, len(offsets))
	for i, offset := range offsets {
		windows[i] = base.Add(offset)
	}
	return &store.DeadLetter{
		ID:               id,
		MessageID:        "m-" + id,
		TenantID:         tenant,
		BatchID:          batchID,
		RequestID:        "req-" + id,
		Reason:           store.DeadLetterDeliveryExhausted,
		Detail:           "every delivery attempt failed",
		DeliveryAttempts: 5,
		DeadLetteredAt:   at,
		PublishedAt:      at.Add(-time.Minute),
		ReceivedAt:       at.Add(-2 * time.Minute),
		PayloadBytes:     512,
		PointCount:       3,
		OldestPoint:      base,
		NewestPoint:      base.Add(time.Minute),
		Metrics:          []store.DeadLetterMetric{{Metric: "cpu.util", Kind: "gauge", Points: 3}},
		Sample: []store.DeadLetterPoint{{
			Metric: "cpu.util", Kind: "gauge", Value: 1.5, Timestamp: base,
			Labels: map[string]string{"host": "a"},
		}},
		Windows: windows,
	}
}

// forgetDeadLetters removes a test's rows, so a shared development database
// is not left with open dead letters for its aggregator to keep checking.
func forgetDeadLetters(t *testing.T, db *store.DB, tenants ...string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := db.Pool().Exec(ctx,
			`DELETE FROM dead_letters WHERE tenant_id = ANY($1) OR message_id LIKE $2`,
			tenants, "m-"+tenants[0]+"%"); err != nil {
			t.Errorf("remove test dead letters: %v", err)
		}
	})
}

func commit(t *testing.T, db *store.DB, tenant, batchID string, offsets ...time.Duration) {
	t.Helper()
	for _, offset := range offsets {
		r := rollup(tenant, "cpu.util", offset, telemetry.KindGauge, 1)
		if err := db.Flush(context.Background(), []aggregate.Rollup{r},
			[]store.Contribution{contribution(tenant, batchID, offset)}); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
}

func mustRecord(t *testing.T, db *store.DB, d *store.DeadLetter) {
	t.Helper()
	inserted, err := db.RecordDeadLetter(context.Background(), d)
	if err != nil {
		t.Fatalf("RecordDeadLetter(%s): %v", d.ID, err)
	}
	if !inserted {
		t.Fatalf("RecordDeadLetter(%s) reported a duplicate for a new dead letter", d.ID)
	}
}

func mustReconcile(t *testing.T, db *store.DB) {
	t.Helper()
	if _, _, err := db.ReconcileDeadLetters(context.Background(), reconcileAll); err != nil {
		t.Fatalf("ReconcileDeadLetters: %v", err)
	}
}

func readDeadLetter(t *testing.T, db *store.DB, tenant, id string) store.DeadLetter {
	t.Helper()
	d, found, err := db.DeadLetter(context.Background(), tenant, id)
	if err != nil {
		t.Fatalf("DeadLetter(%s): %v", id, err)
	}
	if !found {
		t.Fatalf("DeadLetter(%s) was not found", id)
	}
	return d
}

func TestDeadLetterRoundTripsAndStaysWithItsTenant(t *testing.T) {
	db, tenant := openDB(t)
	other := tenant + "-other"
	forgetDeadLetters(t, db, tenant, other)
	ctx := context.Background()
	at := time.Now().UTC().Truncate(time.Microsecond)

	want := deadLetter(tenant, tenant+"-a", "batch-a", at, 0, time.Minute)
	mustRecord(t, db, want)

	// A redelivery of the same dead letter changes nothing.
	again, err := db.RecordDeadLetter(ctx, want)
	if err != nil || again {
		t.Fatalf("recording the same dead letter again: inserted=%v err=%v, want false and nil", again, err)
	}

	got := readDeadLetter(t, db, tenant, want.ID)
	if got.BatchID != "batch-a" || got.RequestID != want.RequestID || got.Reason != want.Reason ||
		got.Detail != want.Detail || got.DeliveryAttempts != 5 || got.PayloadBytes != 512 || got.PointCount != 3 {
		t.Errorf("round trip changed the description: %+v", got)
	}
	for name, pair := range map[string][2]time.Time{
		"dead-lettered": {got.DeadLetteredAt, at},
		"published":     {got.PublishedAt, at.Add(-time.Minute)},
		"received":      {got.ReceivedAt, at.Add(-2 * time.Minute)},
		"oldest point":  {got.OldestPoint, base},
		"newest point":  {got.NewestPoint, base.Add(time.Minute)},
	} {
		if !pair[0].Equal(pair[1]) {
			t.Errorf("%s time = %s, want %s", name, pair[0], pair[1])
		}
	}
	if len(got.Metrics) != 1 || got.Metrics[0] != want.Metrics[0] {
		t.Errorf("metrics = %+v, want %+v", got.Metrics, want.Metrics)
	}
	if len(got.Sample) != 1 || got.Sample[0].Metric != "cpu.util" || got.Sample[0].Value != 1.5 ||
		got.Sample[0].Labels["host"] != "a" || !got.Sample[0].Timestamp.Equal(base) {
		t.Errorf("sample = %+v", got.Sample)
	}
	if got.WindowCount != 2 || len(got.Windows) != 2 || !got.Windows[1].Equal(base.Add(time.Minute)) {
		t.Errorf("windows = %v (count %d), want the two the batch feeds", got.Windows, got.WindowCount)
	}
	if got.Resolved() || got.CommittedCount != 0 || len(got.Committed) != 0 {
		t.Errorf("a dead letter with no committed window is resolved=%v committed=%d", got.Resolved(), got.CommittedCount)
	}

	// Another tenant can neither list it nor read it by ID.
	if rows, listErr := db.DeadLetters(ctx, other, store.DeadLetterFilter{Limit: 10}); listErr != nil || len(rows) != 0 {
		t.Errorf("another tenant listed %d dead letters (err %v), want none", len(rows), listErr)
	}
	if _, found, readErr := db.DeadLetter(ctx, other, want.ID); readErr != nil || found {
		t.Errorf("another tenant read the dead letter by ID: found=%v err=%v", found, readErr)
	}
	if summary, sumErr := db.DeadLetterSummary(ctx, other); sumErr != nil || summary.Open != 0 || summary.Resolved != 0 {
		t.Errorf("another tenant's summary = %+v (err %v), want empty", summary, sumErr)
	}
}

func TestUnattributedDeadLetterIsStoredButUnreachable(t *testing.T) {
	db, tenant := openDB(t)
	forgetDeadLetters(t, db, tenant)
	ctx := context.Background()

	orphan := deadLetter("", tenant+"-orphan", "", time.Now().UTC())
	orphan.Reason = store.DeadLetterInvalidEnvelope
	orphan.Windows = nil
	mustRecord(t, db, orphan)

	var stored int
	if err := db.Pool().QueryRow(ctx,
		`SELECT count(*) FROM dead_letters WHERE id = $1 AND tenant_id IS NULL`, orphan.ID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != 1 {
		t.Fatalf("an unattributed dead letter was not stored without a tenant (found %d)", stored)
	}

	// No tenant value reaches it, least of all the empty one.
	for name, call := range map[string]func() error{
		"list":    func() error { _, err := db.DeadLetters(ctx, "", store.DeadLetterFilter{Limit: 10}); return err },
		"read":    func() error { _, _, err := db.DeadLetter(ctx, "", orphan.ID); return err },
		"summary": func() error { _, err := db.DeadLetterSummary(ctx, ""); return err },
	} {
		if err := call(); err == nil {
			t.Errorf("%s with an empty tenant succeeded; it must be refused", name)
		}
	}
	if _, found, err := db.DeadLetter(ctx, tenant, orphan.ID); err != nil || found {
		t.Errorf("a tenant read an unattributed dead letter: found=%v err=%v", found, err)
	}
}

func TestDeadLetterResolvesOnceTheLedgerCoversEveryWindow(t *testing.T) {
	db, tenant := openDB(t)
	forgetDeadLetters(t, db, tenant)
	ctx := context.Background()

	d := deadLetter(tenant, tenant+"-a", "batch-a", time.Now().UTC(), 0, time.Minute)
	mustRecord(t, db, d)

	mustReconcile(t, db)
	if got := readDeadLetter(t, db, tenant, d.ID); got.Resolved() || got.CommittedCount != 0 {
		t.Fatalf("with nothing committed: resolved=%v committed=%d", got.Resolved(), got.CommittedCount)
	}

	// One of two windows committed: partly stored, still open.
	commit(t, db, tenant, "batch-a", 0)
	mustReconcile(t, db)
	got := readDeadLetter(t, db, tenant, d.ID)
	if got.Resolved() || got.CommittedCount != 1 || len(got.Committed) != 1 || !got.Committed[0].Equal(base) {
		t.Fatalf("with one window committed: resolved=%v committed=%v", got.Resolved(), got.Committed)
	}
	summary, err := db.DeadLetterSummary(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Open != 1 || summary.Resolved != 0 || summary.OpenPoints != 3 || summary.OldestOpen.IsZero() {
		t.Errorf("summary while open = %+v", summary)
	}

	// A different batch committing the other window is not this one's data.
	commit(t, db, tenant, "batch-other", time.Minute)
	mustReconcile(t, db)
	if readDeadLetter(t, db, tenant, d.ID).Resolved() {
		t.Fatal("another batch's claim resolved this dead letter")
	}

	commit(t, db, tenant, "batch-a", time.Minute)
	mustReconcile(t, db)
	got = readDeadLetter(t, db, tenant, d.ID)
	if !got.Resolved() || got.CommittedCount != 2 {
		t.Fatalf("with every window committed: resolved=%v committed=%d", got.Resolved(), got.CommittedCount)
	}
	summary, err = db.DeadLetterSummary(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Open != 0 || summary.Resolved != 1 || summary.OpenPoints != 0 || !summary.OldestOpen.IsZero() {
		t.Errorf("summary once resolved = %+v", summary)
	}

	// A resolved dead letter is left alone: nothing is rechecked or undone.
	resolvedAt := got.ResolvedAt
	mustReconcile(t, db)
	if after := readDeadLetter(t, db, tenant, d.ID); !after.ResolvedAt.Equal(resolvedAt) {
		t.Errorf("resolved_at moved from %s to %s on a later pass", resolvedAt, after.ResolvedAt)
	}
}

func TestDeadLetterForCommittedBatchIsResolvedWhenRecorded(t *testing.T) {
	db, tenant := openDB(t)
	forgetDeadLetters(t, db, tenant)

	// The data committed, and the message was dead-lettered anyway: a lost
	// acknowledgement. It must not raise an alarm, even before reconciliation.
	commit(t, db, tenant, "batch-a", 0, time.Minute)
	d := deadLetter(tenant, tenant+"-a", "batch-a", time.Now().UTC(), 0, time.Minute)
	mustRecord(t, db, d)

	if got := readDeadLetter(t, db, tenant, d.ID); !got.Resolved() || got.CommittedCount != 2 {
		t.Fatalf("recorded after its commit: resolved=%v committed=%d, want resolved with 2", got.Resolved(), got.CommittedCount)
	}

	// Only part committed: stored as partly committed, and open.
	commit(t, db, tenant, "batch-b", 0)
	partial := deadLetter(tenant, tenant+"-b", "batch-b", time.Now().UTC(), 0, time.Minute)
	mustRecord(t, db, partial)
	if got := readDeadLetter(t, db, tenant, partial.ID); got.Resolved() || got.CommittedCount != 1 {
		t.Fatalf("recorded after a partial commit: resolved=%v committed=%d, want open with 1", got.Resolved(), got.CommittedCount)
	}
}

func TestCommittedWindowsSurviveLedgerPruning(t *testing.T) {
	db, tenant := openDB(t)
	forgetDeadLetters(t, db, tenant)
	ctx := context.Background()

	d := deadLetter(tenant, tenant+"-a", "batch-a", time.Now().UTC(), 0, time.Minute)
	mustRecord(t, db, d)
	commit(t, db, tenant, "batch-a", 0)
	mustReconcile(t, db)

	// The ledger forgets the first window's claim, as retention would.
	if _, err := db.Pool().Exec(ctx, `DELETE FROM processed_batches WHERE tenant_id = $1`, tenant); err != nil {
		t.Fatal(err)
	}
	mustReconcile(t, db)
	if got := readDeadLetter(t, db, tenant, d.ID); got.CommittedCount != 1 {
		t.Fatalf("pruning the ledger changed the committed windows to %d, want 1", got.CommittedCount)
	}

	// The second window commits later. Counting the ledger afresh would see
	// one claim of two and leave a fully stored batch looking incomplete.
	commit(t, db, tenant, "batch-a", time.Minute)
	mustReconcile(t, db)
	if got := readDeadLetter(t, db, tenant, d.ID); !got.Resolved() || got.CommittedCount != 2 {
		t.Fatalf("after the second window: resolved=%v committed=%d, want resolved with 2", got.Resolved(), got.CommittedCount)
	}
}

func TestUnreadableDeadLetterIsNeverResolved(t *testing.T) {
	db, tenant := openDB(t)
	forgetDeadLetters(t, db, tenant)
	ctx := context.Background()

	d := deadLetter(tenant, tenant+"-a", "", time.Now().UTC())
	d.Reason = store.DeadLetterInvalidEnvelope
	d.PointCount = 0
	d.Metrics, d.Sample = nil, nil
	d.RawPreview, d.RawTruncated = `{"schema_version":"2"`, true
	mustRecord(t, db, d)
	mustReconcile(t, db)

	got := readDeadLetter(t, db, tenant, d.ID)
	if got.Resolved() || got.WindowCount != 0 {
		t.Fatalf("a payload that names no windows: resolved=%v windows=%d", got.Resolved(), got.WindowCount)
	}
	if got.RawPreview != d.RawPreview || !got.RawTruncated {
		t.Errorf("raw preview = %q truncated=%v", got.RawPreview, got.RawTruncated)
	}
	if got.Metrics == nil || got.Sample == nil {
		t.Errorf("empty metrics and sample must read back as empty lists, got %v and %v", got.Metrics, got.Sample)
	}
	summary, err := db.DeadLetterSummary(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Open != 1 || summary.OpenUnreadable != 1 || summary.OpenPoints != 0 {
		t.Errorf("summary = %+v, want one open, unreadable dead letter", summary)
	}
}

func TestDeadLettersPageNewestFirstWithoutGapsOrRepeats(t *testing.T) {
	db, tenant := openDB(t)
	forgetDeadLetters(t, db, tenant)
	ctx := context.Background()
	newest := time.Now().UTC().Truncate(time.Microsecond)

	// Seven dead letters, three of them at the same instant, so the page
	// boundary has to fall inside a tie.
	var want []string
	for i := range 7 {
		at := newest.Add(-time.Duration(i) * time.Second)
		if i >= 2 && i <= 4 {
			at = newest.Add(-2 * time.Second)
		}
		id := fmt.Sprintf("%s-%d", tenant, i)
		d := deadLetter(tenant, id, "batch-"+id, at, 0)
		mustRecord(t, db, d)
	}
	// Every other one is committed, so the states interleave.
	for i := 0; i < 7; i += 2 {
		commit(t, db, tenant, fmt.Sprintf("batch-%s-%d", tenant, i), 0)
	}
	mustReconcile(t, db)
	// Ties break on ID, descending.
	want = []string{
		tenant + "-0", tenant + "-1",
		tenant + "-4", tenant + "-3", tenant + "-2",
		tenant + "-5", tenant + "-6",
	}

	page := func(state string, limit int) []string {
		t.Helper()
		var (
			ids   []string
			after *store.DeadLetterPosition
		)
		for {
			rows, err := db.DeadLetters(ctx, tenant, store.DeadLetterFilter{State: state, After: after, Limit: limit})
			if err != nil {
				t.Fatalf("DeadLetters: %v", err)
			}
			if len(rows) > limit {
				t.Fatalf("a page of %d rows exceeded its limit of %d", len(rows), limit)
			}
			for i := range rows {
				ids = append(ids, rows[i].ID)
				if rows[i].Sample != nil || rows[i].Windows != nil {
					t.Fatalf("a listing carried the sample or window list of %s", rows[i].ID)
				}
			}
			if len(rows) < limit {
				return ids
			}
			last := rows[len(rows)-1]
			after = &store.DeadLetterPosition{DeadLetteredAt: last.DeadLetteredAt, ID: last.ID}
		}
	}

	for _, limit := range []int{1, 2, 3, 100} {
		if got := page("", limit); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("pages of %d = %v, want %v", limit, got, want)
		}
	}
	open := []string{tenant + "-1", tenant + "-3", tenant + "-5"}
	resolved := []string{tenant + "-0", tenant + "-4", tenant + "-2", tenant + "-6"}
	if got := page(store.DeadLetterOpen, 2); fmt.Sprint(got) != fmt.Sprint(open) {
		t.Errorf("open = %v, want %v", got, open)
	}
	if got := page(store.DeadLetterResolved, 2); fmt.Sprint(got) != fmt.Sprint(resolved) {
		t.Errorf("resolved = %v, want %v", got, resolved)
	}

	summary, err := db.DeadLetterSummary(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Open != 3 || summary.Resolved != 4 || !summary.Newest.Equal(newest) ||
		!summary.OldestOpen.Equal(newest.Add(-5*time.Second)) {
		t.Errorf("summary = %+v, want 3 open, 4 resolved, newest %s", summary, newest)
	}
}

func TestPruneDeadLettersDeletesOnlyPastRetention(t *testing.T) {
	db, tenant := openDB(t)
	forgetDeadLetters(t, db, tenant)
	ctx := context.Background()

	old := deadLetter(tenant, tenant+"-old", "batch-old", time.Now().UTC().Add(-40*24*time.Hour), 0)
	recent := deadLetter(tenant, tenant+"-recent", "batch-recent", time.Now().UTC().Add(-time.Hour), 0)
	mustRecord(t, db, old)
	mustRecord(t, db, recent)

	if _, err := db.PruneDeadLetters(ctx, 30*24*time.Hour); err != nil {
		t.Fatalf("PruneDeadLetters: %v", err)
	}
	rows, err := db.DeadLetters(ctx, tenant, store.DeadLetterFilter{Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].ID != recent.ID {
		t.Fatalf("after pruning at 30 days the tenant has %d dead letters, want only the recent one", len(rows))
	}
	if _, err := db.PruneDeadLetters(ctx, 0); err == nil {
		t.Error("a zero retention must be refused, not treated as delete everything")
	}
}

// openOwnIndexStatus opens the database with an index-status table that no
// other process can write to.
//
// The status row is the one row every replica shares, and so does every other
// test process pointed at this database. While a test watches the row, the
// recorder under test in another package reports to it, and a time that test
// says must not move then moves. So the test watches a copy of the table that
// is its own: a schema ahead of the shared one on its connections' search
// path holds it, and every other table is still the shared one. The shared
// handle is returned too, to stand for those other processes.
func openOwnIndexStatus(t *testing.T) (own, shared *store.DB, tenant string) {
	t.Helper()
	shared, tenant = openDB(t)
	ctx := context.Background()

	schema := "index_status_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	exec := func(statement string) {
		t.Helper()
		if _, err := shared.Pool().Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	exec(`CREATE SCHEMA ` + schema)
	t.Cleanup(func() {
		if _, err := shared.Pool().Exec(context.Background(), `DROP SCHEMA `+schema+` CASCADE`); err != nil {
			t.Errorf("drop schema %s: %v", schema, err)
		}
	})
	// The same columns, key and check: still a table that holds one row.
	exec(`CREATE TABLE ` + schema + `.dead_letter_index_status
	          (LIKE public.dead_letter_index_status INCLUDING ALL)`)

	dsn, err := url.Parse(os.Getenv(dsnEnvVar))
	if err != nil {
		t.Fatalf("parse %s: %v", dsnEnvVar, err)
	}
	query := dsn.Query()
	query.Set("search_path", schema+",public")
	dsn.RawQuery = query.Encode()
	own, err = store.Open(ctx, store.Config{DSN: dsn.String(), MaxConns: 4}, discardLogger())
	if err != nil {
		t.Fatalf("open with a private index status: %v", err)
	}
	t.Cleanup(own.Close)
	return own, shared, tenant
}

func TestIndexStatusMovesOnlyWhenTheQueueIsBeingRead(t *testing.T) {
	db, others, tenant := openOwnIndexStatus(t)
	ctx := context.Background()

	checked := func() time.Time {
		t.Helper()
		summary, err := db.DeadLetterSummary(ctx, tenant)
		if err != nil {
			t.Fatalf("DeadLetterSummary: %v", err)
		}
		return summary.CheckedAt
	}
	reported := func() time.Time {
		t.Helper()
		var at time.Time
		if err := db.Pool().QueryRow(ctx, `SELECT reported_at FROM dead_letter_index_status`).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at
	}

	started := time.Now().Add(-time.Second)
	if err := db.ReportDeadLetterIndex(ctx, true); err != nil {
		t.Fatalf("ReportDeadLetterIndex: %v", err)
	}
	first := checked()
	if first.Before(started) {
		t.Fatalf("checked at %s after reporting that the queue is being read at about %s", first, started)
	}

	// Alive but unable to read: the report lands, and the time a reader is
	// shown stays where it was, so it goes stale instead of vouching.
	time.Sleep(15 * time.Millisecond)
	if err := db.ReportDeadLetterIndex(ctx, false); err != nil {
		t.Fatal(err)
	}
	// Another process reading its own queue, on the table everyone shares,
	// at the worst moment. It is not this index, and must not look like it.
	if err := others.ReportDeadLetterIndex(ctx, true); err != nil {
		t.Fatal(err)
	}
	if got := checked(); !got.Equal(first) {
		t.Errorf("checked time moved from %s to %s on a report that the queue is not being read", first, got)
	}
	if !reported().After(first) {
		t.Error("a report that the queue is not being read was not recorded at all")
	}

	time.Sleep(15 * time.Millisecond)
	if err := db.ReportDeadLetterIndex(ctx, true); err != nil {
		t.Fatal(err)
	}
	if got := checked(); !got.After(first) {
		t.Errorf("checked time stayed at %s after the queue was read again", got)
	}

	var rows int
	if err := db.Pool().QueryRow(ctx, `SELECT count(*) FROM dead_letter_index_status`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Errorf("the status table holds %d rows, want the one every replica shares", rows)
	}
}
