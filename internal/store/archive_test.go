package store_test

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/jon-jc/fluxgate/internal/aggregate"
	"github.com/jon-jc/fluxgate/internal/store"
	"github.com/jon-jc/fluxgate/internal/telemetry"
)

// Compaction tests write windows more than a year before base and compact only
// windows older than this horizon, so they never touch another test's rows.
var compactBefore = base.Add(-300 * 24 * time.Hour)

func compactOld(t *testing.T, db *store.DB) int64 {
	t.Helper()
	n, err := db.CompactRollups(context.Background(), time.Since(compactBefore))
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func flushInBatches(t *testing.T, db *store.DB, rollups []aggregate.Rollup) {
	t.Helper()
	for i := 0; i < len(rollups); i += 2000 {
		if err := db.Flush(context.Background(), rollups[i:min(i+2000, len(rollups))], nil); err != nil {
			t.Fatal(err)
		}
	}
}

func tenantRows(t *testing.T, db *store.DB, table, tenant string) (rows, count int64) {
	t.Helper()
	err := db.Pool().QueryRow(context.Background(),
		"SELECT count(*), COALESCE(sum(count), 0) FROM "+table+" WHERE tenant_id = $1", tenant).Scan(&rows, &count)
	if err != nil {
		t.Fatal(err)
	}
	return rows, count
}

// Expired windows become hours, merged exactly as a bucketed read merges them,
// and nothing about an hourly or coarser read changes: compaction is invisible
// at the resolution it keeps.
func TestCompactionKeepsHoursExactlyAsTheyRead(t *testing.T) {
	db, tenant := openDB(t)
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(3, 5))
	start := -400 * 24 * time.Hour
	var batch []aggregate.Rollup
	for w := range 180 {
		offset := start + time.Duration(w)*time.Minute
		for _, kind := range []telemetry.Kind{telemetry.KindGauge, telemetry.KindCounter, telemetry.KindHistogram} {
			v := make([]float64, 1+rng.IntN(4))
			for i := range v {
				v[i] = math.Round(rng.Float64()*10000) / 10
			}
			batch = append(batch, rollup(tenant, "aged.metric", offset, kind, v...))
		}
	}
	flushInBatches(t, db, batch)

	filter := store.QueryFilter{TenantID: tenant, Metric: "aged.metric",
		From: base.Add(start), To: base.Add(start + 3*time.Hour)}
	stored, err := db.Query(ctx, filter)
	if err != nil || len(stored) != 540 {
		t.Fatalf("stored windows: %d, %v", len(stored), err)
	}
	hourly := filter
	hourly.Step = time.Hour
	before, err := db.Query(ctx, hourly)
	if err != nil {
		t.Fatal(err)
	}

	if n := compactOld(t, db); n < 540 {
		t.Fatalf("compacted %d windows, want at least 540", n)
	}
	if rows, _ := tenantRows(t, db, "rollups", tenant); rows != 0 {
		t.Fatalf("%d windows left in rollups after compaction", rows)
	}

	archived, err := db.Query(ctx, filter)
	if err != nil || len(archived) != 9 {
		t.Fatalf("archived hours: %d, %v; want 3 hours x 3 series", len(archived), err)
	}
	want := mergeByHand(stored, time.Hour)
	for i := range archived {
		got := &archived[i]
		key := fmt.Sprintf("%s|%s|%d", got.Kind, got.LabelHash, got.WindowStart.Unix())
		w, ok := want[key]
		sumOK := ok && math.Abs(got.Sum-w.Sum) <= 1e-9*math.Max(1, math.Abs(w.Sum))
		if !ok || got.Count != w.Count || !sumOK || got.Min != w.Min || got.Max != w.Max ||
			got.Last != w.Last || !got.LastEventAt.Equal(w.LastEventAt) || !got.WindowEnd.Equal(w.WindowEnd) ||
			fmt.Sprint(got.Buckets) != fmt.Sprint(w.Buckets) {
			t.Fatalf("archived hour %s:\n got %+v\nwant %+v", key, *got, w)
		}
	}

	after, err := db.Query(ctx, hourly)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(summarise(before)) != fmt.Sprint(summarise(after)) {
		t.Fatalf("an hourly read changed across compaction:\nbefore %v\n after %v", summarise(before), summarise(after))
	}
}

func summarise(rows []store.StoredRollup) []string {
	out := make([]string, len(rows))
	for i := range rows {
		r := &rows[i]
		out[i] = fmt.Sprintf("%s/%s/%d c=%d s=%.6f mn=%g mx=%g l=%g b=%v", r.Kind, r.LabelHash,
			r.WindowStart.Unix(), r.Count, r.Sum, r.Min, r.Max, r.Last, r.Buckets)
	}
	return out
}

// More windows than one compaction chunk, compacted by three replicas at once.
// Every window must be counted in its hour exactly once: a chunk loop that
// stopped on archive rows written rather than windows consumed would strand
// all but the first chunk, and replicas taking the same window would count it
// twice.
func TestConcurrentCompactionCountsEveryWindowOnce(t *testing.T) {
	db, tenant := openDB(t)
	const windows = 10_050
	start := -500 * 24 * time.Hour
	batch := make([]aggregate.Rollup, windows)
	for w := range batch {
		batch[w] = rollup(tenant, "chunked.archive", start+time.Duration(w)*time.Minute, telemetry.KindCounter, 1, 2)
	}
	flushInBatches(t, db, batch)

	var wg sync.WaitGroup
	var mu sync.Mutex
	var consumed int64
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n := compactOld(t, db)
			mu.Lock()
			consumed += n
			mu.Unlock()
		}()
	}
	wg.Wait()

	if rows, _ := tenantRows(t, db, "rollups", tenant); rows != 0 {
		t.Fatalf("%d windows stranded in rollups after concurrent compaction", rows)
	}
	if consumed < windows {
		t.Fatalf("compactors reported %d windows, want at least %d", consumed, windows)
	}
	hours, observations := tenantRows(t, db, "rollups_archive", tenant)
	if hours != (windows+59)/60 || observations != 2*windows {
		t.Fatalf("archive holds %d hours with %d observations, want %d hours with %d",
			hours, observations, (windows+59)/60, 2*windows)
	}
}

// A window replayed from the broker long after its hour was archived lands in
// rollups again, and the next compaction merges it into the hour rather than
// overwriting or duplicating it -- the same additive rule the writer uses.
func TestLateReplayMergesIntoAnArchivedHour(t *testing.T) {
	db, tenant := openDB(t)
	ctx := context.Background()
	offset := -450 * 24 * time.Hour
	flushInBatches(t, db, []aggregate.Rollup{rollup(tenant, "replayed.metric", offset, telemetry.KindGauge, 5)})
	compactOld(t, db)

	late := rollup(tenant, "replayed.metric", offset+10*time.Minute, telemetry.KindGauge, 9, 7)
	flushInBatches(t, db, []aggregate.Rollup{late})
	compactOld(t, db)

	rows, err := db.Query(ctx, store.QueryFilter{TenantID: tenant, Metric: "replayed.metric",
		From: base.Add(offset), To: base.Add(offset + time.Hour)})
	if err != nil || len(rows) != 1 {
		t.Fatalf("hour after replay: %d rows, %v", len(rows), err)
	}
	if r := rows[0]; r.Count != 3 || r.Sum != 21 || r.Min != 5 || r.Max != 9 || r.Last != 7 {
		t.Fatalf("replayed window not merged into its hour: %+v", r)
	}
}

func TestPruneArchiveRespectsItsOwnHorizon(t *testing.T) {
	db, tenant := openDB(t)
	ctx := context.Background()
	flushInBatches(t, db, []aggregate.Rollup{
		rollup(tenant, "archive.horizon", -600*24*time.Hour, telemetry.KindGauge, 1),
		rollup(tenant, "archive.horizon", -350*24*time.Hour, telemetry.KindGauge, 1),
	})
	compactOld(t, db)
	if hours, _ := tenantRows(t, db, "rollups_archive", tenant); hours != 2 {
		t.Fatalf("archived %d hours, want 2", hours)
	}
	if _, err := db.PruneArchive(ctx, time.Since(base.Add(-500*24*time.Hour))); err != nil {
		t.Fatal(err)
	}
	if hours, _ := tenantRows(t, db, "rollups_archive", tenant); hours != 1 {
		t.Fatalf("%d archived hours after pruning, want only the one inside the horizon", hours)
	}
}
