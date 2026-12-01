package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jon-jc/fluxgate/internal/aggregate"
)

// QueryFilter selects which rollups to read.
type QueryFilter struct {
	// TenantID scopes the query. It always comes from the caller's credential,
	// never from a request parameter.
	TenantID string
	// Metric is the metric name to read.
	Metric string
	// From and To bound the window starts read, half-open: [From, To).
	From time.Time
	To   time.Time
	// Labels restricts results to series whose labels contain all of these.
	Labels map[string]string
	// Limit caps the rows returned.
	Limit int
	// Step, when positive, merges stored windows into epoch-aligned buckets of
	// this width inside the database; each returned row is one bucket. Zero
	// returns stored windows as they are.
	Step time.Duration
	// OmitBuckets skips histogram buckets, for reads that will not compute a
	// percentile. At 150 counters a row they dominate a histogram's size, and
	// fetching them for a sum would spend the read budget on data the answer
	// never touches.
	OmitBuckets bool
}

// maxQueryRows bounds any single read. A query spanning a year of one-minute
// windows across a thousand series would otherwise try to materialise half a
// billion rows into one HTTP response.
const maxQueryRows = 50_001 // includes one overflow sentinel for the HTTP result cap

// Query reads rollups matching a filter, newest window first.
//
// Label filtering uses JSONB containment rather than a join against a labels
// table. The rollup already carries its labels, so containment answers the
// question in one index lookup, and adding a normalised label table would mean
// a join on every read to reconstruct data the row already holds.
func (db *DB) Query(ctx context.Context, f QueryFilter) ([]StoredRollup, error) {
	if f.Limit <= 0 || f.Limit > maxQueryRows {
		f.Limit = maxQueryRows
	}
	if f.Step > 0 {
		return db.queryBuckets(ctx, f)
	}

	// Parameters are bound, never interpolated: a tenant ID or a label value
	// reaching a query string as text is how a filter becomes an injection.
	args := []any{f.TenantID, f.Metric, f.From, f.To}

	var labelClause string
	if len(f.Labels) > 0 {
		encoded, err := json.Marshal(f.Labels)
		if err != nil {
			return nil, fmt.Errorf("query: encode label filter: %w", err)
		}
		args = append(args, encoded)
		labelClause = fmt.Sprintf(" AND labels @> $%d::jsonb", len(args))
	}

	args = append(args, f.Limit)

	columns := `tenant_id, metric, kind, label_hash, labels, window_start, window_end,
		count, sum, min, max, last, last_event_at, ` + bucketsColumn("buckets", f.OmitBuckets) + ` AS buckets`
	where := `tenant_id = $1 AND metric = $2 AND window_start >= $3 AND window_start < $4` + labelClause
	sql := `
		SELECT ` + columns + `
		  FROM ` + bothTiers(columns, where) + `
		 ORDER BY window_start DESC, kind, label_hash
		 LIMIT $` + fmt.Sprint(len(args))

	rows, err := db.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("query rollups: %w", err)
	}
	defer rows.Close()

	var out []StoredRollup
	var usedBytes int
	for rows.Next() {
		var (
			r         StoredRollup
			rawLabels []byte
		)
		if err := rows.Scan(
			&r.TenantID, &r.Metric, &r.Kind, &r.LabelHash, &rawLabels,
			&r.WindowStart, &r.WindowEnd,
			&r.Count, &r.Sum, &r.Min, &r.Max, &r.Last, &r.LastEventAt, &r.Buckets,
		); err != nil {
			return nil, fmt.Errorf("query rollups: scan: %w", err)
		}
		usedBytes += readRowBytes(r, rawLabels)
		if usedBytes > maxQueryBytes {
			return nil, ErrReadBudget
		}
		if len(rawLabels) > 0 {
			if err := json.Unmarshal(rawLabels, &r.Labels); err != nil {
				return nil, fmt.Errorf("query rollups: decode labels: %w", err)
			}
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("query rollups: %w", err)
	}
	return out, nil
}

// queryBuckets reads a range merged into buckets of f.Step, newest first.
//
// A month of one-minute windows is 43,200 rows per series: past the response
// point cap for any metric with two series, and past the read budget for many
// more. Merging in the database returns one row per bucket instead, and every
// statistic merges exactly: counts and sums add, minima and maxima take the
// extreme, the last value is the one with the latest event (larger on a tie,
// as when writing), and histograms add bucket by bucket -- the fixed layout of
// ADR 4 is what makes that last one possible.
//
// Buckets come from date_bin against the Unix epoch, so a bucket's boundaries
// do not depend on the range a caller asked for: panning a chart never moves
// a point. A stored window lies wholly inside one bucket only when the step is
// a multiple of the window size. Where it is not, the window is counted in the
// bucket containing its start, and Straddles says so rather than leaving the
// caller to wonder why a bucket looks heavy.
func (db *DB) queryBuckets(ctx context.Context, f QueryFilter) ([]StoredRollup, error) {
	if f.Step < time.Second || f.Step%time.Second != 0 {
		return nil, fmt.Errorf("query buckets: step %s is not a whole number of seconds", f.Step)
	}
	args := []any{f.TenantID, f.Metric, f.From, f.To}

	var labelClause string
	if len(f.Labels) > 0 {
		encoded, err := json.Marshal(f.Labels)
		if err != nil {
			return nil, fmt.Errorf("query buckets: encode label filter: %w", err)
		}
		args = append(args, encoded)
		labelClause = fmt.Sprintf(" AND labels @> $%d::jsonb", len(args))
	}
	args = append(args, int64(f.Step/time.Second))
	step := fmt.Sprintf("($%d::bigint * interval '1 second')", len(args))
	args = append(args, f.Limit)

	columns := `kind, label_hash, labels, window_start, window_end,
		count, sum, min, max, last, last_event_at, ` + bucketsColumn("buckets", f.OmitBuckets) + ` AS buckets`
	where := `tenant_id = $1 AND metric = $2 AND window_start >= $3 AND window_start < $4` + labelClause
	sql := `
		WITH binned AS (
		    SELECT r.*,
		           date_bin(` + step + `, window_start,
		                    TIMESTAMPTZ '1970-01-01 00:00:00+00') AS bucket
		      FROM ` + bothTiers(columns, where) + `
		)
		SELECT kind, label_hash, any_value(labels),
		       bucket, bucket + ` + step + `,
		       sum(count)::bigint, sum(sum), min(min), max(max),
		       (array_agg(last ORDER BY last_event_at DESC, last DESC))[1],
		       max(last_event_at),
		       ` + bucketsColumn("fluxgate_bucket_sum(buckets)", f.OmitBuckets) + `,
		       bool_or(window_end > bucket + ` + step + `),
		       (extract(epoch FROM max(window_end - window_start)) * 1000000)::bigint
		  FROM binned
		 GROUP BY kind, label_hash, bucket
		 ORDER BY bucket DESC, kind, label_hash
		 LIMIT $` + fmt.Sprint(len(args))

	rows, err := db.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("query buckets: %w", err)
	}
	defer rows.Close()

	var out []StoredRollup
	var usedBytes int
	for rows.Next() {
		var (
			r          StoredRollup
			rawLabels  []byte
			windowUsec int64
		)
		if err := rows.Scan(
			&r.Kind, &r.LabelHash, &rawLabels,
			&r.WindowStart, &r.WindowEnd,
			&r.Count, &r.Sum, &r.Min, &r.Max, &r.Last, &r.LastEventAt, &r.Buckets,
			&r.Straddles, &windowUsec,
		); err != nil {
			return nil, fmt.Errorf("query buckets: scan: %w", err)
		}
		r.TenantID, r.Metric = f.TenantID, f.Metric
		r.StoredWindow = time.Duration(windowUsec) * time.Microsecond
		usedBytes += readRowBytes(r, rawLabels)
		if usedBytes > maxQueryBytes {
			return nil, ErrReadBudget
		}
		if len(rawLabels) > 0 {
			if err := json.Unmarshal(rawLabels, &r.Labels); err != nil {
				return nil, fmt.Errorf("query buckets: decode labels: %w", err)
			}
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("query buckets: %w", err)
	}
	return out, nil
}

// bothTiers reads columns from recent rollups and the hourly archive alike.
// Compaction moves a window from one to the other in a single statement, so a
// window is only ever in one of them and the union never counts it twice. The
// filter is applied in each branch, where each table's own indexes serve it.
func bothTiers(columns, where string) string {
	return "(SELECT " + columns + " FROM rollups WHERE " + where +
		" UNION ALL SELECT " + columns + " FROM rollups_archive WHERE " + where + ") AS r"
}

func bucketsColumn(expr string, omit bool) string {
	if omit {
		return "NULL::bigint[]"
	}
	return expr
}

// LabelValues returns the distinct values a label takes for a metric, so a UI
// can offer a filter without the caller guessing.
func (db *DB) LabelValues(
	ctx context.Context, tenantID, metric, label string, limit int,
) ([]string, error) {
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}

	rows, err := db.pool.Query(ctx, `
		SELECT DISTINCT labels ->> $3 AS value
		  FROM `+bothTiers("labels", "tenant_id = $1 AND metric = $2 AND labels ? $3")+`
		 ORDER BY value
		 LIMIT $4`, tenantID, metric, label, limit)
	if err != nil {
		return nil, fmt.Errorf("label values: %w", err)
	}
	defer rows.Close()

	var values []string
	for rows.Next() {
		var v *string
		if err := rows.Scan(&v); err != nil {
			return nil, fmt.Errorf("label values: scan: %w", err)
		}
		if v != nil {
			values = append(values, *v)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("label values: %w", err)
	}
	return values, nil
}

// LabelKeys returns the distinct label keys present on a metric.
func (db *DB) LabelKeys(ctx context.Context, tenantID, metric string, limit int) ([]string, error) {
	if limit <= 0 || limit > 500 {
		limit = 500
	}

	rows, err := db.pool.Query(ctx, `
		SELECT DISTINCT jsonb_object_keys(labels) AS key
		  FROM `+bothTiers("labels", "tenant_id = $1 AND metric = $2")+`
		 ORDER BY key
		 LIMIT $3`, tenantID, metric, limit)
	if err != nil {
		return nil, fmt.Errorf("label keys: %w", err)
	}
	defer rows.Close()

	var keys []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			return nil, fmt.Errorf("label keys: scan: %w", err)
		}
		keys = append(keys, k)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("label keys: %w", err)
	}
	return keys, nil
}

// MetricSummary describes a metric a tenant has data for.
type MetricSummary struct {
	Metric      string    `json:"metric"`
	Kind        string    `json:"kind"`
	SeriesCount int64     `json:"series_count"`
	OldestPoint time.Time `json:"oldest_window"`
	NewestPoint time.Time `json:"newest_window"`
}

// Metrics lists a tenant's metrics with enough context to query them.
//
// Returning the time range alongside each name saves a caller from probing for
// it: a UI that has to guess a range renders an empty chart on its first
// attempt, which reads as "the system is broken" rather than "you asked about
// the wrong hour".
func (db *DB) Metrics(ctx context.Context, tenantID string, limit int) ([]MetricSummary, error) {
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}

	rows, err := db.pool.Query(ctx, `
		SELECT metric,
		       kind,
		       count(DISTINCT label_hash) AS series_count,
		       min(window_start)      AS oldest,
		       max(window_start)      AS newest
		  FROM `+bothTiers("metric, kind, label_hash, window_start", "tenant_id = $1")+`
		 GROUP BY metric, kind
		 ORDER BY metric, kind
		 LIMIT $2`, tenantID, limit)
	if err != nil {
		return nil, fmt.Errorf("list metrics: %w", err)
	}
	defer rows.Close()

	var out []MetricSummary
	for rows.Next() {
		var m MetricSummary
		if err := rows.Scan(
			&m.Metric, &m.Kind, &m.SeriesCount, &m.OldestPoint, &m.NewestPoint,
		); err != nil {
			return nil, fmt.Errorf("list metrics: scan: %w", err)
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list metrics: %w", err)
	}
	return out, nil
}

// SeriesFingerprint renders a label set as a stable string, used as a map key
// when grouping rollups into series.
func SeriesFingerprint(labels map[string]string) string { return aggregate.HashLabels(labels) }
