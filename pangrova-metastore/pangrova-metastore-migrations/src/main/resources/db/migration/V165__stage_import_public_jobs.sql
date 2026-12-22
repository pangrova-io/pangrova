-- Public intent and exact per-path discovery checkpoints. V160 retains physical roots and results.
CREATE TABLE stage_import_jobs (
    import_id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    principal TEXT NOT NULL,
    execution_id TEXT NOT NULL UNIQUE,
    submission_json JSONB NOT NULL,
    discovered_at TIMESTAMPTZ,
    manifest_sha256 TEXT,
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    child_submission_started BOOLEAN NOT NULL DEFAULT FALSE,
    terminal TEXT CHECK (terminal IN ('PUBLISHED', 'ABORTED')),
    next_poll_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK (NOT child_submission_started OR manifest_sha256 IS NOT NULL),
    CHECK ((discovered_at IS NULL) = (manifest_sha256 IS NULL)),
    CHECK (manifest_sha256 IS NULL OR manifest_sha256 ~ '^[0-9a-f]{64}$')
);
CREATE INDEX stage_import_jobs_runnable ON stage_import_jobs(next_poll_at, created_at) WHERE terminal IS NULL;
CREATE TABLE stage_import_job_discovery (
    import_id UUID NOT NULL REFERENCES stage_import_jobs(import_id),
    relative_path TEXT NOT NULL,
    source_json JSONB NOT NULL,
    PRIMARY KEY (import_id, relative_path)
);
