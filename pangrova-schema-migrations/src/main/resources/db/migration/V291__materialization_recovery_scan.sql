-- Bounded scheduling only: original execution/commit proof remains mandatory.
CREATE TABLE materialization.recovery_scan_cursor (
    singleton BOOLEAN PRIMARY KEY CHECK (singleton),
    revision BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0),
    last_attempt_id UUID,
    upper_attempt_id UUID,
    CHECK ((last_attempt_id IS NULL AND upper_attempt_id IS NULL)
        OR (last_attempt_id IS NOT NULL AND upper_attempt_id IS NOT NULL
            AND last_attempt_id < upper_attempt_id))
);
INSERT INTO materialization.recovery_scan_cursor(singleton) VALUES (true);
CREATE INDEX materialization_recovery_scan
    ON materialization.attempts (attempt_id)
    WHERE state IN ('PREPARING','BUILDING','COMMITTED','QUARANTINED');
