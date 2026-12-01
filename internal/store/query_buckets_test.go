package store_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"testing"
	"time"

	"github.com/jon-jc/fluxgate/internal/aggregate"
	"github.com/jon-jc/fluxgate/internal/store"
	"github.com/jon-jc/fluxgate/internal/telemetry"
)

// mergeByHand is the oracle: the bucketed read computed in Go from stored
// windows, one statistic at a time, with the same epoch-anchored boundaries.
func mergeByHand(windows []store.StoredRollup, step time.Duration) map[string]store.StoredRollup {
	out := map[string]store.StoredRollup{}
	for i := range windows {
		w := &windows[i]
		start := time.Unix(0, w.WindowStart.UnixNano()/int64(step)*int64(step)).UTC()
		key := fmt.Sprintf("%s|%s|%d", w.Kind, w.LabelHash, start.Unix())
		b, seen := out[key]
		if !seen {
			b = store.StoredRollup{Kind: w.Kind, LabelHash: w.LabelHash, WindowStart: start,
				WindowEnd: start.Add(step), Min: w.Min, Max: w.Max, Last: w.Last, LastEventAt: w.LastEventAt}
		}
		b.Count += w.Count
		b.Sum += w.Sum
		b.Min, b.Max = math.Min(b.Min, w.Min), math.Max(b.Max, w.Max)
		if w.LastEventAt.After(b.LastEventAt) || (w.LastEventAt.Equal(b.LastEventAt) && w.Last > b.Last) {
			b.Last, b.LastEventAt = w.Last, w.LastEventAt
		}
		if len(w.Buckets) > 0 {
			if b.Buckets == nil {
				b.Buckets = make([]int64, len(w.Buckets))
			}
			for i, n := range w.Buckets {
				b.Buckets[i] += n
			}
		}
		b.Straddles = b.Straddles || w.WindowEnd.After(b.WindowEnd)
		out[key] = b
	}
	return out
}

// A bucketed read must equal merging the stored windows by hand, statistic by
// statistic, for every kind -- including histograms, merged bucket by bucket in
// the database -- and at steps that do and do not divide the window size.
func TestBucketedQueryMatchesMergingWindowsByHand(t *testing.T) {
	db, tenant := openDB(t)
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(7, 11))
	values := func() []float64 {
		v := make([]float64, 1+rng.IntN(6))
		for i := range v {
			v[i] = math.Round(rng.Float64()*100000) / 100
		}
		return v
	}

	const windows = 40
	var batch []aggregate.Rollup
	for w := range windows {
		offset := time.Duration(w) * time.Minute
		for _, kind := range []telemetry.Kind{telemetry.KindGauge, telemetry.KindCounter, telemetry.KindHistogram} {
			batch = append(batch, rollup(tenant, "step.metric", offset, kind, values()...))
		}
		batch = append(batch, labelledRollup(tenant, "step.metric", offset, map[string]string{"host": "b"}, values()...))
	}
	if err := db.Flush(ctx, batch, nil); err != nil {
		t.Fatal(err)
	}

	filter := store.QueryFilter{TenantID: tenant, Metric: "step.metric", From: base, To: base.Add(windows * time.Minute)}
	stored, err := db.Query(ctx, filter)
	if err != nil || len(stored) != windows*4 {
		t.Fatalf("stored windows: %d, %v", len(stored), err)
	}

	for _, step := range []time.Duration{time.Minute, 5 * time.Minute, 7 * time.Minute, time.Hour, 90 * time.Second} {
		t.Run(step.String(), func(t *testing.T) {
			filter.Step = step
			got, err := db.Query(ctx, filter)
			if err != nil {
				t.Fatal(err)
			}
			want := mergeByHand(stored, step)
			if len(got) != len(want) {
				t.Fatalf("%d buckets, want %d", len(got), len(want))
			}
			straddled := false
			for _, b := range got {
				key := fmt.Sprintf("%s|%s|%d", b.Kind, b.LabelHash, b.WindowStart.Unix())
				w, ok := want[key]
				if !ok {
					t.Fatalf("unexpected bucket %s", key)
				}
				sumOK := math.Abs(b.Sum-w.Sum) <= 1e-9*math.Max(1, math.Abs(w.Sum))
				if b.Count != w.Count || !sumOK || b.Min != w.Min || b.Max != w.Max || b.Last != w.Last ||
					!b.LastEventAt.Equal(w.LastEventAt) || !b.WindowEnd.Equal(w.WindowEnd) ||
					b.Straddles != w.Straddles || fmt.Sprint(b.Buckets) != fmt.Sprint(w.Buckets) {
					t.Fatalf("bucket %s:\n got %+v\nwant %+v", key, b, w)
				}
				if b.Straddles && b.StoredWindow != time.Minute {
					t.Fatalf("straddling bucket reports stored window %s", b.StoredWindow)
				}
				straddled = straddled || b.Straddles
			}
			if wantStraddle := step%time.Minute != 0; straddled != wantStraddle {
				t.Fatalf("straddling = %v, want %v for a %s step over 1m windows", straddled, wantStraddle, step)
			}
		})
	}
}

// Bucket boundaries come from the epoch, not from the requested range, so the
// same instant lands in the same bucket however a chart is panned.
func TestBucketBoundariesDoNotDependOnTheRequestedRange(t *testing.T) {
	db, tenant := openDB(t)
	ctx := context.Background()
	var batch []aggregate.Rollup
	for w := range 30 {
		batch = append(batch, rollup(tenant, "pan.metric", time.Duration(w)*time.Minute, telemetry.KindGauge, float64(w)))
	}
	if err := db.Flush(ctx, batch, nil); err != nil {
		t.Fatal(err)
	}
	starts := func(from time.Time) []int64 {
		rows, err := db.Query(ctx, store.QueryFilter{TenantID: tenant, Metric: "pan.metric",
			From: from, To: base.Add(30 * time.Minute), Step: 10 * time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		var out []int64
		for _, r := range rows {
			out = append(out, r.WindowStart.Unix()%600)
		}
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out
	}
	for _, from := range []time.Time{base, base.Add(3 * time.Minute), base.Add(17 * time.Minute)} {
		for _, offset := range starts(from) {
			if offset != 0 {
				t.Fatalf("from %s: a bucket starts %ds past a 10-minute boundary", from.Format(time.TimeOnly), offset)
			}
		}
	}
}

// The case steps exist for: a month of one-minute windows of a single
// histogram series. Read window by window, it exceeds the read budget outright.
// Merged to the step auto chooses for a month, a percentile succeeds from
// buckets merged in the database; and a sum, which never reads buckets, can go
// as fine as fifteen minutes because the buckets are not fetched at all.
func TestAMonthOfOneSeriesIsReadableOnlyWithAStep(t *testing.T) {
	if testing.Short() {
		t.Skip("writes a month of windows")
	}
	db, tenant := openDB(t)
	ctx := context.Background()
	const windows = 31 * 24 * 60
	for w := 0; w < windows; w += 2000 {
		var batch []aggregate.Rollup
		for i := w; i < min(w+2000, windows); i++ {
			batch = append(batch, rollup(tenant, "month.metric", time.Duration(i)*time.Minute,
				telemetry.KindHistogram, float64(i%97)+0.5, float64(i%13)+1))
		}
		if err := db.Flush(ctx, batch, nil); err != nil {
			t.Fatal(err)
		}
	}
	month := store.QueryFilter{TenantID: tenant, Metric: "month.metric", From: base,
		To: base.Add(windows * time.Minute), Limit: 50_001}

	if _, err := db.Query(ctx, month); !errors.Is(err, store.ErrReadBudget) {
		t.Fatalf("a month of windows read without a step: %v; expected the read budget to refuse it", err)
	}

	percentile := month
	percentile.Step = 2 * time.Hour
	rows, err := db.Query(ctx, percentile)
	if err != nil || len(rows) != windows/120 {
		t.Fatalf("2h buckets: %d rows, %v", len(rows), err)
	}
	for _, r := range rows {
		var observed int64
		for _, n := range r.Buckets {
			observed += n
		}
		if observed != r.Count {
			t.Fatalf("bucket %s: merged histogram holds %d observations, count is %d", r.WindowStart, observed, r.Count)
		}
	}

	sum := month
	sum.Step, sum.OmitBuckets = 15*time.Minute, true
	rows, err = db.Query(ctx, sum)
	if err != nil || len(rows) != windows/15 {
		t.Fatalf("15m sums: %d rows, %v", len(rows), err)
	}
	if rows[0].Buckets != nil {
		t.Fatal("buckets fetched for a read that asked to omit them")
	}
}
