-- Metadata-only preparation for a single original compaction run. A complete
-- terminal page seals the canonical provider plan before any new issuance.
-- Preparing a page never allocates a Worker, a write, or a physical drain.
CREATE TABLE compaction_prepared_plan_pages (
    run_id UUID NOT NULL REFERENCES table_control_maintenance_run(run_id),
    page_ordinal BIGINT NOT NULL CHECK (page_ordinal >= 0),
    plan_admission_sha256 CHAR(64) NOT NULL CHECK (plan_admission_sha256 ~ '^[0-9a-f]{64}$'),
    page_content JSONB NOT NULL,
    terminal BOOLEAN NOT NULL,
    prepared_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, page_ordinal),
    CHECK (page_content ? 'cursor' AND page_content ? 'next'
           AND terminal = (page_content->'next' = 'null'::jsonb))
);

CREATE UNIQUE INDEX compaction_prepared_plan_terminal
    ON compaction_prepared_plan_pages(run_id) WHERE terminal;

-- Preparation appends to the exact original cursor chain, including a prefix
-- already issued by the existing page authority. The same run-row lock
-- serializes preparation and original physical issuance.
CREATE FUNCTION guard_compaction_prepared_plan_page() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    original table_control_maintenance_run%ROWTYPE;
    previous_cursor JSONB;
BEGIN
    IF TG_OP='INSERT' THEN
        SELECT * INTO original FROM table_control_maintenance_run
            WHERE run_id=NEW.run_id FOR UPDATE;
        IF NOT FOUND OR original.state<>'RUNNING' OR original.operation NOT IN ('COMPACT','OPTIMIZE')
            OR NEW.page_content#>>'{cursor,plan,run,runId}' IS DISTINCT FROM NEW.run_id::text
            OR NEW.page_content#>>'{cursor,plan,run,tableId}' IS DISTINCT FROM original.table_id::text
            OR NEW.page_content#>>'{cursor,plan,run,versionBefore}' IS DISTINCT FROM original.version_before
            OR (NEW.page_content#>>'{cursor,ordinal}')::bigint IS DISTINCT FROM NEW.page_ordinal THEN
            RAISE EXCEPTION 'Prepared compaction metadata differs from the original run';
        END IF;
        SELECT tail.page_content->'next' INTO previous_cursor FROM (
            (SELECT page_ordinal,page_content FROM compaction_pages
                WHERE run_id=NEW.run_id ORDER BY page_ordinal DESC LIMIT 1)
            UNION ALL
            (SELECT page_ordinal,page_content FROM compaction_prepared_plan_pages
                WHERE run_id=NEW.run_id ORDER BY page_ordinal DESC LIMIT 1)
        ) tail ORDER BY tail.page_ordinal DESC LIMIT 1;
        IF (NOT FOUND AND NEW.page_ordinal<>0)
            OR (FOUND AND previous_cursor IS DISTINCT FROM NEW.page_content->'cursor') THEN
            RAISE EXCEPTION 'Prepared compaction metadata must append to its original cursor chain';
        END IF;
        RETURN NEW;
    END IF;

    -- Issue atomically moves this exact metadata into the permanent existing
    -- issued-page row. Terminal runs may discard only unissued metadata.
    IF TG_OP='DELETE' AND (
        EXISTS (SELECT 1 FROM compaction_pages p WHERE p.run_id=OLD.run_id
            AND p.page_ordinal=OLD.page_ordinal AND p.page_content=OLD.page_content)
        OR EXISTS (SELECT 1 FROM table_control_maintenance_run r WHERE r.run_id=OLD.run_id
            AND r.state<>'RUNNING')) THEN
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'Prepared compaction metadata remains immutable until its original issuance or terminal run';
END $$;

CREATE TRIGGER compaction_prepared_plan_immutable
    BEFORE INSERT OR UPDATE OR DELETE ON compaction_prepared_plan_pages
    FOR EACH ROW EXECUTE FUNCTION guard_compaction_prepared_plan_page();
CREATE TRIGGER compaction_prepared_plan_no_truncate
    BEFORE TRUNCATE ON compaction_prepared_plan_pages
    FOR EACH STATEMENT EXECUTE FUNCTION reject_write_commit_journal_truncate();

CREATE FUNCTION retire_compaction_prepared_plan_pages() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM compaction_prepared_plan_pages WHERE run_id=NEW.run_id;
    RETURN NEW;
END $$;

CREATE TRIGGER compaction_prepared_plan_retirement
    AFTER UPDATE OF state ON table_control_maintenance_run
    FOR EACH ROW WHEN (OLD.state='RUNNING' AND NEW.state<>'RUNNING')
    EXECUTE FUNCTION retire_compaction_prepared_plan_pages();
