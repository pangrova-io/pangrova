-- ============================================================================
-- V339: Query audit records report only quantities the Coordinator can prove.
-- Target dialect: PostgreSQL 15+
--
-- V7 declared every resource counter NOT NULL DEFAULT 0, so the ledger could not
-- represent "never measured": a query whose Native telemetry was not retained was
-- stored as a full set of audited zeros. Row and byte totals also have no provable
-- source at the query level - summing per-operator counters across a Velox pipeline
-- counts the rows one operator hands to the next, and peak memory is not summable
-- across operators that coexist in one pipeline - so those columns are removed.
-- The counters that do come from the retention-bounded Native attempt reports are
-- renamed to state that provenance. No data migration accompanies this change.
-- ============================================================================

ALTER TABLE query_audit_records
    DROP COLUMN task_count,
    DROP COLUMN cpu_time_ms,
    DROP COLUMN peak_memory_bytes,
    DROP COLUMN spilled_bytes,
    DROP COLUMN input_rows,
    DROP COLUMN input_bytes,
    DROP COLUMN output_bytes,
    DROP COLUMN shuffle_read_bytes,
    DROP COLUMN shuffle_write_bytes;

ALTER TABLE query_audit_records
    ADD COLUMN native_attempt_count BIGINT,
    ADD COLUMN native_cpu_time_ms BIGINT,
    ADD COLUMN native_spilled_bytes BIGINT;

-- A defaulted zero is indistinguishable from an audited zero, and output rows exist
-- only when a connector commit proved them.
ALTER TABLE query_audit_records
    ALTER COLUMN stage_count DROP DEFAULT,
    ALTER COLUMN wall_time_ms DROP DEFAULT,
    ALTER COLUMN output_rows DROP DEFAULT,
    ALTER COLUMN output_rows DROP NOT NULL;

-- The split-profile ledger had no publisher: the Native runtime never emitted a split completion
-- event, so the table V102 created was decorative. It is retired forward rather than rewritten
-- in place, because published migration bytes are immutable.
DROP TABLE IF EXISTS query_split_profiles;
