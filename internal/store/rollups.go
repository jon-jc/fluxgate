package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jon-jc/fluxgate/internal/aggregate"
)

// ErrContributionConflict requires redelivery after an overlapping flush.
var ErrContributionConflict = errors.New("contribution already committed; rebuild uncommitted windows")

// mergeRollup merges one window's aggregate into the stored row.
//
// The merge is additive rather than replacing, so a window flushed in two
// pieces -- by two replicas, or by one replica across a restart -- ends up with
// the same totals as if it had been flushed once. That is only sound because
// every statistic is associative, which is also why `last` is resolved by event
// time rather than by which write arrived second.
const insertRollups = `
INSERT INTO rollups (
	tenant_id, metric, kind, label_hash,
	window_start, window_end, labels,
	count, sum, min, max, last, last_event_at, buckets, revision
) SELECT tenant_id, metric, kind, label_hash, window_start, window_end, labels,
         count, sum, min, max, last, last_event_at, buckets, revision
  FROM jsonb_to_recordset($1::jsonb) AS input (
    tenant_id text, metric text, kind text, label_hash text,
    window_start timestamptz, window_end timestamptz, labels jsonb,
    count bigint, sum double precision, min double precision, max double precision,
    last double precision, last_event_at timestamptz, buckets bigint[], revision bigint
  ) ORDER BY tenant_id, metric, kind, label_hash, window_start `

const mergeRollup = `
ON CONFLICT (tenant_id, metric, kind, label_hash, window_start) DO UPDATE SET
	count         = rollups.count + EXCLUDED.count,
	sum           = rollups.sum + EXCLUDED.sum,
	min           = LEAST(rollups.min, EXCLUDED.min),
	max           = GREATEST(rollups.max, EXCLUDED.max),
	last          = CASE
	                    WHEN EXCLUDED.last_event_at > rollups.last_event_at THEN EXCLUDED.last
                        WHEN EXCLUDED.last_event_at = rollups.last_event_at THEN GREATEST(EXCLUDED.last, rollups.last)
                        ELSE rollups.last
	                END,
	last_event_at = GREATEST(rollups.last_event_at, EXCLUDED.last_event_at),
	buckets       = fluxgate_array_add(rollups.buckets, EXCLUDED.buckets),
	updated_at    = clock_timestamp(),
	revision      = EXCLUDED.revision
`

// Contribution records that one batch supplied data to one window.
//
// The window is part of the identity, not decoration: a batch that straddles a
// boundary contributes to two windows that flush independently, and each has to
// be recorded exactly when it commits.
type Contribution struct {
	BatchID     string
	TenantID    string
	WindowStart time.Time
}

// Key renders a contribution for use as a map key.
func (c Contribution) Key() string {
	return c.TenantID + "\x00" + c.BatchID + "@" + c.WindowStart.UTC().Format(time.RFC3339Nano)
}

// Flush writes a set of rollups and records the contributions that produced
// them, in one transaction.
//
// The single transaction is the entire correctness argument. Rollups and the
// delivery ledger commit together, so there is no interval in which the data
// is stored but the contribution is not recorded, or the reverse. Combined
// with acknowledging the message only after this returns, that turns Pub/Sub
// at-least-once delivery into exactly-once accumulation:
//
//   - Crash before commit: no ledger entry, no acknowledgement. Redelivery
//     re-accumulates, and the result is correct.
//   - Crash after commit, before acknowledgement: the ledger entry exists.
//     Redelivery finds it, skips that window, and the result is correct.
//
// contributions may be empty, for a flush triggered by a timer rather than by
// newly arrived data.
func (db *DB) Flush(ctx context.Context, rollups []aggregate.Rollup, contributions []Contribution) error {
	if len(rollups) == 0 && len(contributions) == 0 {
		return nil
	}

	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("flush: begin: %w", err)
	}
	// Rollback after a successful commit is a no-op, so this is safe to defer
	// unconditionally and removes every early-return leak.
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()

	// Lock tenants in a consistent order before writing any ledger/rollup rows.
	// A revision becomes visible only at commit, so a reader cannot advance past
	// another transaction that still has unseen changes for the same tenant.
	revisions := make(map[string]int64)
	for i := range rollups {
		revisions[rollups[i].Key.TenantID] = 0
	}
	tenants := make([]string, 0, len(revisions))
	for tenant := range revisions {
		tenants = append(tenants, tenant)
	}
	sort.Strings(tenants)
	for _, tenant := range tenants {
		var revision int64
		if revisionErr := tx.QueryRow(ctx, `INSERT INTO tenant_revisions (tenant_id, revision) VALUES ($1, 1)
			ON CONFLICT (tenant_id) DO UPDATE SET revision = tenant_revisions.revision + 1
			RETURNING revision`, tenant).Scan(&revision); revisionErr != nil {
			return fmt.Errorf("assign rollup revision: %w", revisionErr)
		}
		revisions[tenant] = revision
	}

	// Claim the ledger entries before applying any totals. A competing replica
	// may have passed its read check already. Any overlap rolls back the whole
	// flush, including non-overlapping entries; redelivery rebuilds those safely.
	claims := append([]Contribution(nil), contributions...)
	sort.Slice(claims, func(i, j int) bool { return claims[i].Key() < claims[j].Key() })
	for start := 0; start < len(claims); start += flushBatchRows {
		chunk := claims[start:min(start+flushBatchRows, len(claims))]
		args := make([]any, 0, len(chunk)*3)
		for _, c := range chunk {
			args = append(args, c.TenantID, c.BatchID, c.WindowStart)
		}
		statement := `INSERT INTO processed_batches (tenant_id, batch_id, window_start) VALUES ` +
			valueTuples(len(chunk), 3) + ` ON CONFLICT (tenant_id, batch_id, window_start) DO NOTHING`
		tag, claimErr := tx.Exec(ctx, statement, args...)
		if claimErr != nil {
			return fmt.Errorf("claim contributions: %w", claimErr)
		}
		if len(rollups) > 0 && tag.RowsAffected() != int64(len(chunk)) {
			return fmt.Errorf("claim contributions: %w", ErrContributionConflict)
		}
	}
	// Consistent row ordering prevents concurrent multi-series flush deadlocks.
	rollups = append([]aggregate.Rollup(nil), rollups...)
	sort.Slice(rollups, func(i, j int) bool {
		a, b := rollups[i], rollups[j]
		if a.Key.TenantID != b.Key.TenantID {
			return a.Key.TenantID < b.Key.TenantID
		}
		if a.Key.Metric != b.Key.Metric {
			return a.Key.Metric < b.Key.Metric
		}
		if a.Key.Kind != b.Key.Kind {
			return a.Key.Kind < b.Key.Kind
		}
		if a.Key.LabelHash != b.Key.LabelHash {
			return a.Key.LabelHash < b.Key.LabelHash
		}
		return a.Window.Start.Before(b.Window.Start)
	})

	for start := 0; start < len(rollups); {
		end := min(start+flushBatchRows, len(rollups))
		// PostgreSQL forbids updating one key twice in a single INSERT. Engine
		// collections contain unique keys, but retain additive behavior for a
		// caller supplying duplicate rows by separating adjacent equal keys.
		for i := start + 1; i < end; i++ {
			if rollups[i].Key == rollups[i-1].Key && rollups[i].Window.Start.Equal(rollups[i-1].Window.Start) {
				end = i
				break
			}
		}
		chunk := make([]flushRow, end-start)
		for i := start; i < end; i++ {
			r := &rollups[i]
			buckets, _ := r.Acc.Buckets() // nil for kinds without a histogram
			chunk[i-start] = flushRow{
				TenantID: r.Key.TenantID, Metric: r.Key.Metric, Kind: string(r.Key.Kind), LabelHash: r.Key.LabelHash,
				WindowStart: r.Window.Start, WindowEnd: r.Window.End, Labels: orEmpty(r.Labels),
				Count: r.Acc.Count, Sum: r.Acc.Sum, Min: r.Acc.MinValue(), Max: r.Acc.MaxValue(), Last: r.Acc.Last,
				LastEventAt: time.Unix(0, r.Acc.LastTimestampUnixNano).UTC(), Buckets: buckets, Revision: revisions[r.Key.TenantID],
			}
		}
		encoded, encodeErr := json.Marshal(chunk)
		if encodeErr != nil {
			return fmt.Errorf("flush: encode rollups: %w", encodeErr)
		}
		if _, writeErr := tx.Exec(ctx, insertRollups+mergeRollup, encoded); writeErr != nil {
			return fmt.Errorf("write rollups: %w", writeErr)
		}
		start = end
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("flush: commit: %w", err)
	}
	return nil
}

// Bound encoded SQL buffers while retaining ONE transaction for every claim
// and rollup. A later chunk failure must roll back all earlier chunks.
const flushBatchRows = 256

// Typed JSON keeps one stable prepared statement instead of thousands of
// per-row parameters. PostgreSQL converts count/buckets/revision directly to
// bigint (never through float64); nil buckets become SQL NULL.
type flushRow struct {
	TenantID    string            `json:"tenant_id"`
	Metric      string            `json:"metric"`
	Kind        string            `json:"kind"`
	LabelHash   string            `json:"label_hash"`
	WindowStart time.Time         `json:"window_start"`
	WindowEnd   time.Time         `json:"window_end"`
	Labels      map[string]string `json:"labels"`
	Count       int64             `json:"count"`
	Sum         float64           `json:"sum"`
	Min         float64           `json:"min"`
	Max         float64           `json:"max"`
	Last        float64           `json:"last"`
	LastEventAt time.Time         `json:"last_event_at"`
	Buckets     []int64           `json:"buckets"`
	Revision    int64             `json:"revision"`
}

// Claim data remains parameterized with at most 256 rows and 768 parameters.
func valueTuples(rows, columns int) string {
	var out strings.Builder
	out.Grow(rows * columns * 7)
	parameter := 1
	var digits [20]byte
	for row := range rows {
		if row > 0 {
			out.WriteByte(',')
		}
		out.WriteByte('(')
		for col := range columns {
			if col > 0 {
				out.WriteByte(',')
			}
			out.WriteByte('$')
			out.Write(strconv.AppendInt(digits[:0], int64(parameter), 10))
			parameter++
		}
		out.WriteByte(')')
	}
	return out.String()
}

// SeenContributions returns which of the given (batch, window) pairs have
// already been committed.
//
// It is the durable half of duplicate suppression: the in-memory guard covers a
// redelivery within one process lifetime, and this covers one that arrives
// after a restart. Both are needed -- a redelivery before the flush is not in
// the database yet, and one after a restart is not in memory.
func (db *DB) SeenContributions(ctx context.Context, tenantID, batchID string, windows []time.Time) (map[string]bool, error) {
	if batchID == "" || len(windows) == 0 {
		return map[string]bool{}, nil
	}

	rows, err := db.pool.Query(ctx, `
		SELECT window_start FROM processed_batches
		 WHERE tenant_id = $1 AND batch_id = $2 AND window_start = ANY($3)`, tenantID, batchID, windows)
	if err != nil {
		return nil, fmt.Errorf("seen contributions: %w", err)
	}
	defer rows.Close()

	seen := make(map[string]bool, len(windows))
	for rows.Next() {
		var start time.Time
		if err := rows.Scan(&start); err != nil {
			return nil, fmt.Errorf("seen contributions: scan: %w", err)
		}
		seen[Contribution{TenantID: tenantID, BatchID: batchID, WindowStart: start}.Key()] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("seen contributions: %w", err)
	}
	return seen, nil
}

// PruneProcessedBatches reclaims ledger entries older than the retention
// period.
//
// The ledger only has to outlive the longest redelivery Pub/Sub could produce.
// Keeping it beyond that grows a table forever to guard against a duplicate
// that can no longer arrive.
func (db *DB) PruneProcessedBatches(ctx context.Context, olderThan time.Duration) (int64, error) {
	if olderThan <= 0 {
		return 0, errors.New("ledger retention must be positive")
	}
	return db.pruneChunks(ctx, `DELETE FROM processed_batches WHERE ctid IN (
		SELECT ctid FROM processed_batches WHERE processed_at < now() - $1 * interval '1 second'
		ORDER BY processed_at LIMIT 10000 FOR UPDATE SKIP LOCKED)`, olderThan.Seconds())
}

// PruneIngestRequests reclaims expired retry payloads in bounded transactions.
func (db *DB) PruneIngestRequests(ctx context.Context) (int64, error) {
	return db.pruneChunks(ctx, `WITH expired AS (
	 SELECT tenant_id, idempotency_key FROM ingest_requests
	 WHERE expires_at < now() ORDER BY expires_at LIMIT 10000
	 FOR UPDATE SKIP LOCKED
	) DELETE FROM ingest_requests r USING expired e
	 WHERE r.tenant_id=e.tenant_id AND r.idempotency_key=e.idempotency_key`)
}

// PruneRollups deletes rollups whose window ended before the retention
// horizon.
func (db *DB) PruneRollups(ctx context.Context, olderThan time.Duration) (int64, error) {
	if olderThan <= 0 {
		return 0, errors.New("rollup retention must be positive")
	}
	return db.pruneChunks(ctx, `DELETE FROM rollups WHERE ctid IN (
		SELECT ctid FROM rollups WHERE window_end < now() - $1 * interval '1 second'
		ORDER BY window_end LIMIT 10000 FOR UPDATE SKIP LOCKED)`, olderThan.Seconds())
}

// Continue across chunks rather than limiting cleanup to 10,000 rows per hour.
// Short transactions and SKIP LOCKED let replicas prune without blocking writes.
func (db *DB) pruneChunks(ctx context.Context, statement string, args ...any) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var total int64
	for {
		tag, err := db.pool.Exec(ctx, statement, args...)
		if err != nil {
			return total, fmt.Errorf("retention chunk after %d rows: %w", total, err)
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < 10000 {
			return total, nil
		}
	}
}

// StoredRollup is a rollup read back from the database.
type StoredRollup struct {
	TenantID    string
	Metric      string
	Kind        string
	LabelHash   string
	Labels      map[string]string
	WindowStart time.Time
	WindowEnd   time.Time
	Count       int64
	Sum         float64
	Min         float64
	Max         float64
	Last        float64
	LastEventAt time.Time
	Buckets     []int64
	// Revision is the tenant commit revision that last wrote the row. Only the
	// live tail reads it; other reads leave it zero.
	Revision int64
	// StoredWindow and Straddles describe a bucketed read: the widest stored
	// window merged into this bucket, and whether any of them extended past
	// the bucket's end. Zero for reads of stored windows.
	StoredWindow time.Duration
	Straddles    bool
}

// Mean returns the arithmetic mean over the window.
func (s StoredRollup) Mean() float64 {
	if s.Count == 0 {
		return 0
	}
	return s.Sum / float64(s.Count)
}

// QueryRollups reads rollups for one metric over a half-open time range.
//
// The range is half-open so that consecutive queries tile without either
// double-counting the shared boundary or leaving a gap at it.
func (db *DB) QueryRollups(
	ctx context.Context, tenantID, metric string, from, to time.Time, limit int,
) ([]StoredRollup, error) {
	if limit <= 0 {
		limit = 1000
	}

	rows, err := db.pool.Query(ctx, `
		SELECT tenant_id, metric, kind, label_hash, labels,
		       window_start, window_end,
		       count, sum, min, max, last, last_event_at, buckets
		  FROM rollups
		 WHERE tenant_id = $1
		   AND metric = $2
		   AND window_start >= $3
		   AND window_start < $4
		 ORDER BY window_start DESC, label_hash
		 LIMIT $5`,
		tenantID, metric, from, to, limit)
	if err != nil {
		return nil, fmt.Errorf("query rollups: %w", err)
	}
	defer rows.Close()

	var out []StoredRollup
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

// ListMetrics returns the distinct metric names a tenant has data for.
func (db *DB) ListMetrics(ctx context.Context, tenantID string, limit int) ([]string, error) {
	if limit <= 0 {
		limit = 500
	}

	rows, err := db.pool.Query(ctx, `
		SELECT DISTINCT metric FROM rollups
		 WHERE tenant_id = $1
		 ORDER BY metric
		 LIMIT $2`, tenantID, limit)
	if err != nil {
		return nil, fmt.Errorf("list metrics: %w", err)
	}
	defer rows.Close()

	var metrics []string
	for rows.Next() {
		var m string
		if err := rows.Scan(&m); err != nil {
			return nil, fmt.Errorf("list metrics: scan: %w", err)
		}
		metrics = append(metrics, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list metrics: %w", err)
	}
	return metrics, nil
}

func orEmpty(labels map[string]string) map[string]string {
	if labels == nil {
		return map[string]string{}
	}
	return labels
}
