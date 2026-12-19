-- A CDC batch does not create a SQL query journal. Retain its own immutable
-- successfully joined original Worker cohort before publication begins.
-- The execution anchor owns retention; retirement keeps its existing authority.
CREATE TABLE cdc_prepared_worker_execution (
    execution_id VARCHAR(128) NOT NULL REFERENCES execution_anchor(execution_id) ON DELETE CASCADE,
    original_owner VARCHAR(128) NOT NULL,
    original_incarnation VARCHAR(64) NOT NULL,
    original_token BIGINT NOT NULL CHECK (original_token > 0),
    commit_fingerprint TEXT NOT NULL CHECK (commit_fingerprint ~ '^[0-9a-f]{64}$'),
    task_id TEXT NOT NULL,
    attempt_sha256 TEXT NOT NULL CHECK (attempt_sha256 ~ '^[0-9a-f]{64}$'),
    compact_receipt BYTEA NOT NULL CHECK (octet_length(compact_receipt) BETWEEN 1 AND 65536),
    PRIMARY KEY (execution_id, task_id)
);
