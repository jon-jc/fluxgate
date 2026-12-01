package store

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ArchiveResolution is the width of an archived window.
const ArchiveResolution = time.Hour

// compactChunk bounds one compaction transaction, as for every other cleanup.
const compactChunk = 10_000

// CompactRollups moves windows that ended before the retention horizon into
// hourly archive rows, and reports how many windows it moved.
//
// The deletion and the merge are one statement: the windows deleted are the
// windows merged, so a crash mid-compaction leaves each window either still in
// rollups or already in the archive -- never both, never neither -- and a
// window is counted in its hour exactly once. FOR UPDATE SKIP LOCKED lets
// replicas compact concurrently without ever taking the same window twice.
//
// The archive upsert merges as the writer does: counts and sums add, extremes
// take the extreme, the latest event's value wins (the larger on a tie), and
// histograms add bucket by bucket. So an hour's windows may arrive across any
// number of chunks, or a window replayed from the broker long after its hour
// was archived may arrive later still, and the hour comes out the same.
func (db *DB) CompactRollups(ctx context.Context, olderThan time.Duration) (int64, error) {
	if olderThan <= 0 {
		return 0, errors.New("rollup retention must be positive")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	var total int64
	for {
		// A chunk is judged by windows consumed, not by archive rows written:
		// ten thousand one-minute windows may merge into under two hundred
		// hours, and stopping on that count would strand the rest.
		var consumed int64
		err := db.pool.QueryRow(ctx, `
			WITH expired AS (
			    DELETE FROM rollups WHERE ctid IN (
			        SELECT ctid FROM rollups
			         WHERE window_end < now() - $1 * interval '1 second'
			         ORDER BY window_end
			         LIMIT $2
			           FOR UPDATE SKIP LOCKED)
			    RETURNING tenant_id, metric, kind, label_hash, labels, window_start,
			              count, sum, min, max, last, last_event_at, buckets
			), hourly AS (
			    SELECT tenant_id, metric, kind, label_hash, any_value(labels) AS labels,
			           date_bin(interval '1 hour', window_start,
			                    TIMESTAMPTZ '1970-01-01 00:00:00+00') AS hour,
			           sum(count)::bigint AS count, sum(sum) AS sum,
			           min(min) AS min, max(max) AS max,
			           (array_agg(last ORDER BY last_event_at DESC, last DESC))[1] AS last,
			           max(last_event_at) AS last_event_at,
			           fluxgate_bucket_sum(buckets) AS buckets
			      FROM expired
			     GROUP BY tenant_id, metric, kind, label_hash, hour
			), archived AS (
			    INSERT INTO rollups_archive AS a
			           (tenant_id, metric, kind, label_hash, labels, window_start, window_end,
			            count, sum, min, max, last, last_event_at, buckets)
			    SELECT tenant_id, metric, kind, label_hash, labels, hour, hour + interval '1 hour',
			           count, sum, min, max, last, last_event_at, buckets
			      FROM hourly
			    ON CONFLICT (tenant_id, metric, kind, label_hash, window_start) DO UPDATE SET
			        count         = a.count + EXCLUDED.count,
			        sum           = a.sum + EXCLUDED.sum,
			        min           = LEAST(a.min, EXCLUDED.min),
			        max           = GREATEST(a.max, EXCLUDED.max),
			        last          = CASE
			                            WHEN EXCLUDED.last_event_at > a.last_event_at THEN EXCLUDED.last
			                            WHEN EXCLUDED.last_event_at = a.last_event_at THEN GREATEST(EXCLUDED.last, a.last)
			                            ELSE a.last
			                        END,
			        last_event_at = GREATEST(a.last_event_at, EXCLUDED.last_event_at),
			        buckets       = fluxgate_array_add(a.buckets, EXCLUDED.buckets)
			    RETURNING 1
			)
			SELECT (SELECT count(*) FROM expired)`,
			olderThan.Seconds(), compactChunk,
		).Scan(&consumed)
		if err != nil {
			return total, fmt.Errorf("compact rollups after %d windows: %w", total, err)
		}
		total += consumed
		if consumed < compactChunk {
			return total, nil
		}
	}
}

// PruneArchive deletes archived hours that ended before the archive horizon.
func (db *DB) PruneArchive(ctx context.Context, olderThan time.Duration) (int64, error) {
	if olderThan <= 0 {
		return 0, errors.New("archive retention must be positive")
	}
	return db.pruneChunks(ctx, `DELETE FROM rollups_archive WHERE ctid IN (
		SELECT ctid FROM rollups_archive WHERE window_end < now() - $1 * interval '1 second'
		ORDER BY window_end LIMIT 10000 FOR UPDATE SKIP LOCKED)`, olderThan.Seconds())
}
