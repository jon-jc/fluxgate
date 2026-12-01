-- Element-wise sum of fixed-layout histogram buckets across any number of rows.
-- A coarse query merges a bucket's windows inside the database, so a percentile
-- over a month comes from merged counts rather than from shipping every window
-- to the service: the property ADR 4 chose fixed layouts for. The combine
-- function lets PostgreSQL merge partial states from parallel workers.
-- Additive: no table changes, and existing services never call it.
CREATE OR REPLACE AGGREGATE fluxgate_bucket_sum(BIGINT[]) (
    SFUNC = fluxgate_array_add,
    STYPE = BIGINT[],
    COMBINEFUNC = fluxgate_array_add,
    PARALLEL = SAFE
);
