-- ============================================================================
-- V340: Add independently proven query-audit measurements without changing history.
-- Existing columns, defaults, constraints, and the historical split ledger remain
-- intact. Legacy counters cannot be retroactively promoted to proven measurements.
-- A new nullable value distinguishes unknown from a measured zero.
-- Target dialect: PostgreSQL 15+
-- ============================================================================

ALTER TABLE query_audit_records
    ADD COLUMN native_attempt_count BIGINT,
    ADD COLUMN native_cpu_time_ms BIGINT,
    ADD COLUMN native_spilled_bytes BIGINT,
    ADD COLUMN commit_proven_output_rows BIGINT;
