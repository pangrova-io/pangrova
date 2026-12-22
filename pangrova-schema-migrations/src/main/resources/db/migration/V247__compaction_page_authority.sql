-- Durable compaction page admission and settlement for distributed maintenance.
-- Each page is one bounded metadata slice of a CompactionPlan; each group within
-- the page has exactly one attempt with exact Worker ownership. Settlement is
-- atomic after all issued owners are durably drained.
-- The original maintenance run is the logical authority; this is not a second
-- journal but the physical page/group/attempt decomposition of one admitted run.

-- One bounded metadata page per compaction run. The page content is the exact
-- CompactionPlanPage serialization; the cursor token identifies continuation.
CREATE TABLE compaction_pages (
    run_id UUID NOT NULL REFERENCES table_control_maintenance_run(run_id),
    page_ordinal BIGINT NOT NULL CHECK(page_ordinal>=0),
    plan_fingerprint VARCHAR(64) NOT NULL CHECK(plan_fingerprint ~ '^[0-9a-f]{64}$'),
    cursor_token TEXT NOT NULL CHECK(btrim(cursor_token)<>''),
    page_content JSONB NOT NULL,
    group_count INT NOT NULL CHECK(group_count>=0),
    issued_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    settled_at TIMESTAMPTZ,
    PRIMARY KEY (run_id, page_ordinal)
);
CREATE INDEX compaction_pages_plan ON compaction_pages(plan_fingerprint);

-- One attempt per compaction group within a page. The attempt is issued before
-- any Worker stage starts; the receipt is recorded after durable drain.
CREATE TABLE compaction_group_attempts (
    run_id UUID NOT NULL,
    page_ordinal BIGINT NOT NULL,
    group_ordinal BIGINT NOT NULL CHECK(group_ordinal>=0),
    attempt_id UUID NOT NULL,
    worker_holder VARCHAR(255) NOT NULL CHECK(btrim(worker_holder)<>''),
    worker_epoch BIGINT NOT NULL CHECK(worker_epoch>0),
    input_inventory_sha256 CHAR(64) NOT NULL CHECK(input_inventory_sha256 ~ '^[0-9a-f]{64}$'),
    input_reference TEXT NOT NULL CHECK(btrim(input_reference)<>''),
    receipt_reference TEXT,
    output_inventory_sha256 CHAR(64) CHECK(output_inventory_sha256 IS NULL OR output_inventory_sha256 ~ '^[0-9a-f]{64}$'),
    output_file_count INT CHECK(output_file_count IS NULL OR output_file_count>=0),
    output_bytes BIGINT CHECK(output_bytes IS NULL OR output_bytes>=0),
    issued_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    settled_at TIMESTAMPTZ,
    PRIMARY KEY (run_id, page_ordinal, group_ordinal),
    FOREIGN KEY (run_id, page_ordinal) REFERENCES compaction_pages(run_id, page_ordinal),
    UNIQUE (run_id, page_ordinal, attempt_id)
);
CREATE INDEX compaction_group_attempts_attempt ON compaction_group_attempts(run_id, attempt_id);

-- Page issuance is immutable: one exact issue per (run, ordinal). Settlement
-- requires all group attempts to be durably drained with matching receipts.
CREATE FUNCTION guard_compaction_page_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.settled_at IS NOT NULL THEN
            RAISE EXCEPTION 'Compaction page cannot be issued as already settled';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='UPDATE' THEN
        -- Only settlement fields may change; content and issuance are immutable.
        IF ROW(OLD.run_id, OLD.page_ordinal, OLD.plan_fingerprint, OLD.cursor_token, OLD.page_content, OLD.group_count, OLD.issued_at)
           IS DISTINCT FROM ROW(NEW.run_id, NEW.page_ordinal, NEW.plan_fingerprint, NEW.cursor_token, NEW.page_content, NEW.group_count, NEW.issued_at) THEN
            RAISE EXCEPTION 'Compaction page content and issuance are immutable';
        END IF;
        IF OLD.settled_at IS NOT NULL THEN
            RAISE EXCEPTION 'Settled compaction page is immutable';
        END IF;
        IF NEW.settled_at IS NULL THEN
            RAISE EXCEPTION 'Compaction page settlement cannot be reverted';
        END IF;
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'Compaction page is immutable';
END;
$$;
CREATE TRIGGER compaction_page_immutable
BEFORE INSERT OR UPDATE OR DELETE ON compaction_pages
FOR EACH ROW EXECUTE FUNCTION guard_compaction_page_immutable();

-- Attempt issuance is immutable; only receipt and settlement may be added.
CREATE FUNCTION guard_compaction_attempt_lifecycle() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.settled_at IS NOT NULL OR NEW.receipt_reference IS NOT NULL THEN
            RAISE EXCEPTION 'Compaction attempt cannot be issued with receipt';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='UPDATE' THEN
        -- Issuance fields are immutable.
        IF ROW(OLD.run_id, OLD.page_ordinal, OLD.group_ordinal, OLD.attempt_id, OLD.worker_holder,
               OLD.worker_epoch, OLD.input_inventory_sha256, OLD.input_reference, OLD.issued_at)
           IS DISTINCT FROM ROW(NEW.run_id, NEW.page_ordinal, NEW.group_ordinal, NEW.attempt_id, NEW.worker_holder,
               NEW.worker_epoch, NEW.input_inventory_sha256, NEW.input_reference, NEW.issued_at) THEN
            RAISE EXCEPTION 'Compaction attempt issuance is immutable';
        END IF;
        IF OLD.settled_at IS NOT NULL THEN
            RAISE EXCEPTION 'Settled compaction attempt is immutable';
        END IF;
        -- Receipt may be added; settlement must accompany receipt.
        IF NEW.receipt_reference IS NOT NULL AND NEW.output_inventory_sha256 IS NULL THEN
            RAISE EXCEPTION 'Compaction receipt requires output inventory';
        END IF;
        IF (NEW.receipt_reference IS NOT NULL) <> (NEW.settled_at IS NOT NULL) THEN
            RAISE EXCEPTION 'Compaction attempt receipt and settlement must commit together';
        END IF;
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'Compaction attempt is immutable';
END;
$$;
CREATE TRIGGER compaction_attempt_lifecycle
BEFORE INSERT OR UPDATE OR DELETE ON compaction_group_attempts
FOR EACH ROW EXECUTE FUNCTION guard_compaction_attempt_lifecycle();

-- No truncate: these are durable maintenance evidence.
CREATE TRIGGER compaction_pages_no_truncate
BEFORE TRUNCATE ON compaction_pages
FOR EACH STATEMENT EXECUTE FUNCTION reject_write_commit_journal_truncate();
CREATE TRIGGER compaction_group_attempts_no_truncate
BEFORE TRUNCATE ON compaction_group_attempts
FOR EACH STATEMENT EXECUTE FUNCTION reject_write_commit_journal_truncate();
