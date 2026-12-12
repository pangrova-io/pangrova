-- A single durable scheduling cursor for the existing generation collector.
-- Only potential collection states enter the scan index, before the full
-- established retention and reference predicates are evaluated per page.
CREATE TABLE materialization.generation_gc_cursor (
    singleton BOOLEAN PRIMARY KEY CHECK (singleton),
    revision BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0),
    last_generation_id UUID,
    upper_generation_id UUID,
    CHECK ((last_generation_id IS NULL AND upper_generation_id IS NULL)
        OR (last_generation_id IS NOT NULL AND upper_generation_id IS NOT NULL
            AND last_generation_id < upper_generation_id))
);
INSERT INTO materialization.generation_gc_cursor(singleton) VALUES (true);

CREATE INDEX materialization_generation_gc_scan
    ON materialization.generations (generation_id)
    WHERE state IN ('RETIRED','CANDIDATE','COMMITTED','QUARANTINED');
CREATE INDEX materialization_generation_gc_live_base
    ON materialization.generations (base_generation_id)
    WHERE state IN ('CANDIDATE','COMMITTED','PUBLISHED','QUARANTINED');
