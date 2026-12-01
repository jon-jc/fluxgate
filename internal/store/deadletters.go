package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Why a message is in the dead-letter queue, as far as its payload can say.
const (
	// DeadLetterInvalidEnvelope: the payload does not decode, so every
	// delivery was rejected and replaying it unchanged would fail again.
	DeadLetterInvalidEnvelope = "invalid_envelope"
	// DeadLetterDeliveryExhausted: the payload is valid, and every delivery
	// attempt failed anyway -- storage was unavailable, the aggregator was at
	// capacity, or an acknowledgement was lost. It can be replayed.
	DeadLetterDeliveryExhausted = "delivery_exhausted"
)

// States a listing can be restricted to.
const (
	// DeadLetterOpen: some window the batch feeds is not committed, or the
	// payload could not be read at all.
	DeadLetterOpen = "open"
	// DeadLetterResolved: every window the batch feeds is committed.
	DeadLetterResolved = "resolved"
)

// DeadLetterMetric counts one metric's points in a dead-lettered batch.
type DeadLetterMetric struct {
	Metric string `json:"metric"`
	Kind   string `json:"kind"`
	Points int    `json:"points"`
}

// DeadLetterPoint is one sampled observation from a dead-lettered batch.
type DeadLetterPoint struct {
	Metric    string            `json:"metric"`
	Kind      string            `json:"kind"`
	Value     float64           `json:"value"`
	Timestamp time.Time         `json:"timestamp"`
	Labels    map[string]string `json:"labels"`
}

// DeadLetter describes one message the broker gave up delivering.
//
// It is a description, not the message: the payload stays in Pub/Sub. Zero
// times mean "unknown".
type DeadLetter struct {
	ID        string
	MessageID string
	// TenantID is empty when the message names no tenant; such a dead letter
	// is stored but no credential can read it.
	TenantID  string
	BatchID   string
	RequestID string
	Reason    string
	Detail    string

	DeliveryAttempts   int
	SourceSubscription string

	DeadLetteredAt time.Time
	PublishedAt    time.Time
	ReceivedAt     time.Time
	RecordedAt     time.Time

	PayloadBytes int
	PointCount   int
	OldestPoint  time.Time
	NewestPoint  time.Time

	// Metrics are the batch's metrics by point count, largest first, cut off
	// at a bound; MetricsTruncated says the list is incomplete.
	Metrics          []DeadLetterMetric
	MetricsTruncated bool
	// Sample is a bounded prefix of the batch's points. Listings leave it nil.
	Sample []DeadLetterPoint
	// RawPreview is a bounded prefix of a payload that did not decode.
	RawPreview   string
	RawTruncated bool

	// Windows are the window starts the batch feeds, ascending, and Committed
	// those among them the delivery ledger has shown as written. Listings fill
	// only the counts.
	Windows        []time.Time
	WindowCount    int
	Committed      []time.Time
	CommittedCount int
	ResolvedAt     time.Time
}

// Resolved reports whether every window the batch feeds is committed.
func (d DeadLetter) Resolved() bool { return !d.ResolvedAt.IsZero() }

// RecordDeadLetter indexes one dead letter and reports whether it was new.
//
// The same statement reads the delivery ledger, so a batch whose data is
// already committed -- dead-lettered only because an acknowledgement was lost
// -- is stored as resolved rather than raising a false alarm until the next
// reconciliation. A redelivery of the same dead letter maps to the same ID and
// changes nothing.
func (db *DB) RecordDeadLetter(ctx context.Context, d *DeadLetter) (bool, error) {
	if d.ID == "" || d.MessageID == "" || d.Reason == "" || d.DeadLetteredAt.IsZero() {
		return false, errors.New("dead letter requires an id, message id, reason and time")
	}
	metrics, err := json.Marshal(orEmptySlice(d.Metrics))
	if err != nil {
		return false, fmt.Errorf("record dead letter: encode metrics: %w", err)
	}
	sample, err := json.Marshal(orEmptySlice(d.Sample))
	if err != nil {
		return false, fmt.Errorf("record dead letter: encode sample: %w", err)
	}

	tag, err := db.pool.Exec(ctx, `
		INSERT INTO dead_letters (
		    id, message_id, tenant_id, batch_id, request_id, reason, detail,
		    delivery_attempts, source_subscription,
		    dead_lettered_at, published_at, received_at,
		    payload_bytes, point_count, oldest_point, newest_point,
		    metrics, metrics_truncated, sample, raw_preview, raw_truncated,
		    windows, window_count, committed, resolved_at)
		SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
		       $17::jsonb, $18, $19::jsonb, $20, $21,
		       $22::timestamptz[], cardinality($22::timestamptz[]), seen.windows,
		       CASE WHEN cardinality($22::timestamptz[]) > 0
		             AND cardinality(seen.windows) = cardinality($22::timestamptz[])
		            THEN now() END
		  FROM (SELECT COALESCE(array_agg(p.window_start ORDER BY p.window_start),
		                        '{}'::timestamptz[]) AS windows
		          FROM processed_batches p
		         WHERE p.tenant_id = $3 AND p.batch_id = $4
		           AND p.window_start = ANY($22::timestamptz[])) seen
		ON CONFLICT (id) DO NOTHING`,
		d.ID, d.MessageID, nullString(d.TenantID), d.BatchID, d.RequestID, d.Reason, d.Detail,
		d.DeliveryAttempts, d.SourceSubscription,
		d.DeadLetteredAt, nullTime(d.PublishedAt), nullTime(d.ReceivedAt),
		d.PayloadBytes, d.PointCount, nullTime(d.OldestPoint), nullTime(d.NewestPoint),
		string(metrics), d.MetricsTruncated, string(sample), d.RawPreview, d.RawTruncated,
		orEmptySlice(d.Windows))
	if err != nil {
		return false, fmt.Errorf("record dead letter: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// ReconcileDeadLetters compares up to limit open dead letters with the
// delivery ledger, least recently checked first, and reports how many it
// checked and how many of those turned out to be fully committed.
//
// Committed windows are accumulated rather than recounted: the ledger is
// pruned on its own schedule, and a window seen committed stays committed
// after its claim has aged out. SKIP LOCKED keeps replicas off each other's
// rows, so several aggregators reconcile disjoint sets.
func (db *DB) ReconcileDeadLetters(ctx context.Context, limit int) (checked, resolved int64, err error) {
	if limit <= 0 {
		return 0, 0, errors.New("reconcile limit must be positive")
	}
	err = db.pool.QueryRow(ctx, `
		WITH due AS (
		    SELECT id, tenant_id, batch_id, windows, committed
		      FROM dead_letters
		     WHERE resolved_at IS NULL AND window_count > 0
		     ORDER BY checked_at
		     LIMIT $1
		       FOR UPDATE SKIP LOCKED
		), merged AS (
		    SELECT d.id, cardinality(d.windows) AS wanted,
		           ARRAY(SELECT DISTINCT w
		                   FROM unnest(d.committed || ARRAY(
		                            SELECT p.window_start
		                              FROM processed_batches p
		                             WHERE p.tenant_id = d.tenant_id
		                               AND p.batch_id = d.batch_id
		                               AND p.window_start = ANY(d.windows))) AS w
		                  ORDER BY w) AS committed
		      FROM due d
		), updated AS (
		    UPDATE dead_letters l
		       SET committed   = m.committed,
		           resolved_at = CASE WHEN cardinality(m.committed) >= m.wanted THEN now() END,
		           checked_at  = clock_timestamp()
		      FROM merged m
		     WHERE l.id = m.id
		    RETURNING l.resolved_at IS NOT NULL AS resolved
		)
		SELECT count(*), count(*) FILTER (WHERE resolved) FROM updated`, limit,
	).Scan(&checked, &resolved)
	if err != nil {
		return 0, 0, fmt.Errorf("reconcile dead letters: %w", err)
	}
	return checked, resolved, nil
}

// PruneDeadLetters deletes dead letters older than the dead-letter retention:
// past it the broker has dropped the message, so nothing could replay it.
func (db *DB) PruneDeadLetters(ctx context.Context, olderThan time.Duration) (int64, error) {
	if olderThan <= 0 {
		return 0, errors.New("dead-letter retention must be positive")
	}
	return db.pruneChunks(ctx, `DELETE FROM dead_letters WHERE ctid IN (
		SELECT ctid FROM dead_letters WHERE dead_lettered_at < now() - $1 * interval '1 second'
		ORDER BY dead_lettered_at LIMIT 10000 FOR UPDATE SKIP LOCKED)`, olderThan.Seconds())
}

// DeadLetterPosition is where a listing left off: the last row returned.
type DeadLetterPosition struct {
	DeadLetteredAt time.Time
	ID             string
}

// DeadLetterFilter selects a page of one tenant's dead letters.
type DeadLetterFilter struct {
	// State is DeadLetterOpen, DeadLetterResolved, or empty for both.
	State string
	// After continues a listing past the given row. Nil starts at the newest.
	After *DeadLetterPosition
	// Limit bounds the page.
	Limit int
}

// deadLetterColumns are the columns a listing reads: everything but the
// sample, the raw preview and the window lists, which only a single dead
// letter's detail needs.
const deadLetterColumns = `id, message_id, batch_id, request_id, reason, detail,
	delivery_attempts, source_subscription,
	dead_lettered_at, published_at, received_at, recorded_at,
	payload_bytes, point_count, oldest_point, newest_point,
	metrics, metrics_truncated, raw_truncated,
	window_count, cardinality(committed), resolved_at`

// DeadLetters lists a tenant's dead letters, newest first.
func (db *DB) DeadLetters(ctx context.Context, tenantID string, f DeadLetterFilter) ([]DeadLetter, error) {
	if tenantID == "" {
		// An empty tenant must never match the rows stored without one.
		return nil, errors.New("list dead letters: tenant is required")
	}
	if f.Limit <= 0 {
		return nil, errors.New("list dead letters: limit must be positive")
	}
	var (
		after   any
		afterID string
	)
	if f.After != nil {
		after, afterID = f.After.DeadLetteredAt, f.After.ID
	}

	rows, err := db.pool.Query(ctx, `
		SELECT `+deadLetterColumns+`
		  FROM dead_letters
		 WHERE tenant_id = $1
		   AND ($2 = '' OR ($2 = 'open') = (resolved_at IS NULL))
		   AND ($3::timestamptz IS NULL OR (dead_lettered_at, id) < ($3::timestamptz, $4))
		 ORDER BY dead_lettered_at DESC, id DESC
		 LIMIT $5`, tenantID, f.State, after, afterID, f.Limit)
	if err != nil {
		return nil, fmt.Errorf("list dead letters: %w", err)
	}
	defer rows.Close()

	var out []DeadLetter
	for rows.Next() {
		d := DeadLetter{TenantID: tenantID}
		var scan deadLetterScan
		if err := rows.Scan(scan.targets(&d)...); err != nil {
			return nil, fmt.Errorf("list dead letters: scan: %w", err)
		}
		if err := scan.finish(&d); err != nil {
			return nil, fmt.Errorf("list dead letters: %w", err)
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list dead letters: %w", err)
	}
	return out, nil
}

// DeadLetter reads one of a tenant's dead letters in full. The boolean is
// false when the tenant has no dead letter with that ID.
func (db *DB) DeadLetter(ctx context.Context, tenantID, id string) (DeadLetter, bool, error) {
	if tenantID == "" {
		return DeadLetter{}, false, errors.New("read dead letter: tenant is required")
	}
	d := DeadLetter{TenantID: tenantID}
	var (
		scan   deadLetterScan
		sample []byte
	)
	err := db.pool.QueryRow(ctx, `
		SELECT `+deadLetterColumns+`, sample, raw_preview, windows, committed
		  FROM dead_letters
		 WHERE tenant_id = $1 AND id = $2`, tenantID, id,
	).Scan(append(scan.targets(&d), &sample, &d.RawPreview, &d.Windows, &d.Committed)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return DeadLetter{}, false, nil
	}
	if err != nil {
		return DeadLetter{}, false, fmt.Errorf("read dead letter: %w", err)
	}
	if err := scan.finish(&d); err != nil {
		return DeadLetter{}, false, fmt.Errorf("read dead letter: %w", err)
	}
	if err := json.Unmarshal(sample, &d.Sample); err != nil {
		return DeadLetter{}, false, fmt.Errorf("read dead letter: decode sample: %w", err)
	}
	for i := range d.Windows {
		d.Windows[i] = d.Windows[i].UTC()
	}
	for i := range d.Committed {
		d.Committed[i] = d.Committed[i].UTC()
	}
	return d, true, nil
}

// DeadLetterSummary counts a tenant's dead letters. It always covers every
// dead letter the tenant has, whatever page or filter a listing used.
type DeadLetterSummary struct {
	// Open and Resolved partition the tenant's dead letters.
	Open     int64
	Resolved int64
	// OpenUnreadable are the open ones whose payload did not decode.
	OpenUnreadable int64
	// OpenPoints is the number of points the open ones carry: counted for a
	// readable payload, as its publisher declared for an unreadable one.
	OpenPoints int64
	// Newest is the most recent dead letter of either state, and OldestOpen
	// the oldest still open. Zero when there is none.
	Newest     time.Time
	OldestOpen time.Time
	// CheckedAt is when the index last confirmed it was reading the
	// dead-letter queue, for any tenant. Zero when it never has: the counts
	// above then describe an index nothing is feeding.
	CheckedAt time.Time
}

// DeadLetterSummary counts a tenant's dead letters by state.
func (db *DB) DeadLetterSummary(ctx context.Context, tenantID string) (DeadLetterSummary, error) {
	if tenantID == "" {
		return DeadLetterSummary{}, errors.New("summarize dead letters: tenant is required")
	}
	var (
		s                             DeadLetterSummary
		newest, oldestOpen, checkedAt *time.Time
	)
	err := db.pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE resolved_at IS NULL),
		       count(*) FILTER (WHERE resolved_at IS NOT NULL),
		       count(*) FILTER (WHERE resolved_at IS NULL AND reason = $2),
		       COALESCE(sum(point_count) FILTER (WHERE resolved_at IS NULL), 0)::bigint,
		       max(dead_lettered_at),
		       min(dead_lettered_at) FILTER (WHERE resolved_at IS NULL),
		       (SELECT receiving_at FROM dead_letter_index_status)
		  FROM dead_letters
		 WHERE tenant_id = $1`, tenantID, DeadLetterInvalidEnvelope,
	).Scan(&s.Open, &s.Resolved, &s.OpenUnreadable, &s.OpenPoints, &newest, &oldestOpen, &checkedAt)
	if err != nil {
		return DeadLetterSummary{}, fmt.Errorf("summarize dead letters: %w", err)
	}
	s.Newest, s.OldestOpen, s.CheckedAt = timeOrZero(newest), timeOrZero(oldestOpen), timeOrZero(checkedAt)
	return s, nil
}

// ReportDeadLetterIndex records that the index is running, and whether it is
// currently reading the dead-letter queue.
//
// Only a report that it is reading moves the time a reader is shown. One that
// it is not still lands, so the row says the index is alive and unable to
// read rather than simply absent.
func (db *DB) ReportDeadLetterIndex(ctx context.Context, receiving bool) error {
	_, err := db.pool.Exec(ctx, `
		INSERT INTO dead_letter_index_status (singleton, reported_at, receiving_at)
		VALUES (true, now(), CASE WHEN $1 THEN now() END)
		ON CONFLICT (singleton) DO UPDATE SET
		    reported_at  = EXCLUDED.reported_at,
		    receiving_at = COALESCE(EXCLUDED.receiving_at, dead_letter_index_status.receiving_at)`,
		receiving)
	if err != nil {
		return fmt.Errorf("report dead-letter index: %w", err)
	}
	return nil
}

// deadLetterScan holds the nullable columns of one row between Scan and finish.
type deadLetterScan struct {
	publishedAt, receivedAt, oldestPoint, newestPoint, resolvedAt *time.Time
	metrics                                                       []byte
}

// targets returns the scan destinations for deadLetterColumns.
func (s *deadLetterScan) targets(d *DeadLetter) []any {
	return []any{
		&d.ID, &d.MessageID, &d.BatchID, &d.RequestID, &d.Reason, &d.Detail,
		&d.DeliveryAttempts, &d.SourceSubscription,
		&d.DeadLetteredAt, &s.publishedAt, &s.receivedAt, &d.RecordedAt,
		&d.PayloadBytes, &d.PointCount, &s.oldestPoint, &s.newestPoint,
		&s.metrics, &d.MetricsTruncated, &d.RawTruncated,
		&d.WindowCount, &d.CommittedCount, &s.resolvedAt,
	}
}

// finish moves the nullable columns into place, in UTC.
func (s *deadLetterScan) finish(d *DeadLetter) error {
	d.DeadLetteredAt, d.RecordedAt = d.DeadLetteredAt.UTC(), d.RecordedAt.UTC()
	d.PublishedAt, d.ReceivedAt = timeOrZero(s.publishedAt), timeOrZero(s.receivedAt)
	d.OldestPoint, d.NewestPoint = timeOrZero(s.oldestPoint), timeOrZero(s.newestPoint)
	d.ResolvedAt = timeOrZero(s.resolvedAt)
	if err := json.Unmarshal(s.metrics, &d.Metrics); err != nil {
		return fmt.Errorf("decode metrics: %w", err)
	}
	return nil
}

func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

func nullString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func timeOrZero(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.UTC()
}

// orEmptySlice keeps a nil slice from being stored as NULL or encoded as null.
func orEmptySlice[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}
