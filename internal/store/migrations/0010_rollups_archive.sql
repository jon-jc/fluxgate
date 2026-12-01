-- Hourly history beyond ROLLUP_RETENTION. When a window ages out of rollups it
-- is merged into its hour here instead of being deleted, in the same statement
-- that deletes it, so every expired window is counted in the archive exactly
-- once. An hour is a sixtieth of the rows of one-minute windows, so a year of
-- archive costs about a fifth of thirty days of rollups. Same key and merge
-- rules as rollups; no revision, because history is never streamed.
-- Additive: services that predate it neither read nor write it.
CREATE TABLE IF NOT EXISTS rollups_archive (
    tenant_id     TEXT             NOT NULL,
    metric        TEXT             NOT NULL,
    kind          TEXT             NOT NULL,
    label_hash    TEXT             NOT NULL,
    window_start  TIMESTAMPTZ      NOT NULL,
    window_end    TIMESTAMPTZ      NOT NULL,
    labels        JSONB            NOT NULL DEFAULT '{}'::jsonb,
    count         BIGINT           NOT NULL,
    sum           DOUBLE PRECISION NOT NULL,
    min           DOUBLE PRECISION NOT NULL,
    max           DOUBLE PRECISION NOT NULL,
    last          DOUBLE PRECISION NOT NULL,
    last_event_at TIMESTAMPTZ      NOT NULL,
    buckets       BIGINT[],
    PRIMARY KEY (tenant_id, metric, kind, label_hash, window_start)
);
CREATE INDEX IF NOT EXISTS rollups_archive_time_range_idx
    ON rollups_archive (tenant_id, metric, window_start DESC);
CREATE INDEX IF NOT EXISTS rollups_archive_labels_idx
    ON rollups_archive USING GIN (labels jsonb_path_ops);
CREATE INDEX IF NOT EXISTS rollups_archive_window_end_idx
    ON rollups_archive (window_end);
