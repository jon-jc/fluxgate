-- An index of the dead-letter queue.
--
-- Pub/Sub keeps a dead-lettered message for inspection and replay, but a
-- subscription can only be pulled, not searched, and only by someone with
-- access to the project. This table is what a tenant can read instead: one row
-- per dead letter, written by the aggregator from its own subscription on the
-- dead-letter topic.
--
-- A row describes the message rather than holding it: why it could not be
-- delivered, what it carried, which windows it feeds, and a bounded sample of
-- its points. The payload itself stays in Pub/Sub, which remains the only
-- source for a replay. Rows are deleted at the dead-letter retention, so the
-- index never claims more history than the queue could still replay.
--
-- committed lists the windows the delivery ledger shows as written for the
-- batch. When it covers every window the batch feeds, the data reached the
-- rollups after all -- a replay, or a delivery whose acknowledgement was lost
-- -- and resolved_at records when the aggregator noticed. It is kept here
-- rather than derived on read because the ledger is pruned on its own
-- schedule, and a recovered batch must not turn back into a missing one.
--
-- Additive: services that predate it neither read nor write it.
CREATE TABLE IF NOT EXISTS dead_letters (
    -- Derived from the dead-letter topic's message ID and publish time, so a
    -- redelivery of the same dead letter maps to the same row.
    id                  TEXT          PRIMARY KEY,
    message_id          TEXT          NOT NULL,
    -- NULL when the message names no tenant. Such a row is reachable by no
    -- credential: every read is an equality on the caller's tenant.
    tenant_id           TEXT,
    batch_id            TEXT          NOT NULL DEFAULT '',
    request_id          TEXT          NOT NULL DEFAULT '',
    reason              TEXT          NOT NULL,
    detail              TEXT          NOT NULL DEFAULT '',
    delivery_attempts   INTEGER       NOT NULL DEFAULT 0,
    source_subscription TEXT          NOT NULL DEFAULT '',
    dead_lettered_at    TIMESTAMPTZ   NOT NULL,
    published_at        TIMESTAMPTZ,
    received_at         TIMESTAMPTZ,
    recorded_at         TIMESTAMPTZ   NOT NULL DEFAULT now(),
    payload_bytes       INTEGER       NOT NULL DEFAULT 0,
    point_count         INTEGER       NOT NULL DEFAULT 0,
    oldest_point        TIMESTAMPTZ,
    newest_point        TIMESTAMPTZ,
    metrics             JSONB         NOT NULL DEFAULT '[]'::jsonb,
    metrics_truncated   BOOLEAN       NOT NULL DEFAULT false,
    sample              JSONB         NOT NULL DEFAULT '[]'::jsonb,
    raw_preview         TEXT          NOT NULL DEFAULT '',
    raw_truncated       BOOLEAN       NOT NULL DEFAULT false,
    windows             TIMESTAMPTZ[] NOT NULL DEFAULT '{}',
    window_count        INTEGER       NOT NULL DEFAULT 0,
    committed           TIMESTAMPTZ[] NOT NULL DEFAULT '{}',
    resolved_at         TIMESTAMPTZ,
    checked_at          TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- A tenant's dead letters, newest first, which is every read the API serves.
CREATE INDEX IF NOT EXISTS dead_letters_tenant_idx
    ON dead_letters (tenant_id, dead_lettered_at DESC, id DESC);

-- Retention deletes by age across all tenants.
CREATE INDEX IF NOT EXISTS dead_letters_retention_idx
    ON dead_letters (dead_lettered_at);

-- The rows a reconciliation pass still has to compare with the ledger, least
-- recently checked first. A row with no windows cannot be recovered and is
-- never checked.
CREATE INDEX IF NOT EXISTS dead_letters_unresolved_idx
    ON dead_letters (checked_at)
    WHERE resolved_at IS NULL AND window_count > 0;

-- When the index last confirmed it was reading the dead-letter queue.
--
-- An empty list means "there are no dead letters" only while something is
-- looking. Without this row it could equally mean the index is switched off,
-- or cannot reach its subscription, and a reader would have no way to tell
-- good news from no news. Every replica reports into the one row: the queue is
-- being read if any of them is reading it.
CREATE TABLE IF NOT EXISTS dead_letter_index_status (
    singleton    BOOLEAN     PRIMARY KEY DEFAULT true CHECK (singleton),
    reported_at  TIMESTAMPTZ NOT NULL,
    receiving_at TIMESTAMPTZ
);
