-- Stream checkpoint identity and exact ranges survive removal of fenced CDC redo.
-- Legacy receipts whose redo has already gone retain only their original CDC marker.
LOCK TABLE write_commit_journal IN SHARE ROW EXCLUSIVE MODE;
ALTER TABLE write_commit_receipts
    ADD COLUMN cdc_stream_id VARCHAR(255),
    ADD COLUMN cdc_source_epoch VARCHAR(255),
    ADD COLUMN cdc_offset_ranges JSONB,
    ADD COLUMN cdc_checkpoint_timestamp_ms BIGINT,
    ADD CONSTRAINT chk_receipt_cdc_checkpoint CHECK (
        (cdc_stream_id IS NULL AND cdc_source_epoch IS NULL AND cdc_offset_ranges IS NULL
                AND cdc_checkpoint_timestamp_ms IS NULL)
        OR (cdc_write AND cdc_stream_id IS NOT NULL AND cdc_source_epoch IS NOT NULL
                AND cdc_offset_ranges IS NOT NULL AND cdc_checkpoint_timestamp_ms IS NOT NULL));

-- DDL holds the receipt table exclusively until the entire migration commits.
ALTER TABLE write_commit_receipts DISABLE TRIGGER validate_write_commit_receipt_mutation;
UPDATE write_commit_receipts r SET
    cdc_stream_id = w.cdc_stream_id, cdc_source_epoch = w.cdc_source_epoch,
    cdc_offset_ranges = w.cdc_offset_ranges, cdc_checkpoint_timestamp_ms = w.timestamp_ms
FROM write_commit_journal w
WHERE r.query_id = w.query_id AND r.tenant_id = w.tenant_id AND r.commit_fingerprint = w.commit_fingerprint
    AND r.state = w.state AND r.cdc_write AND w.cdc_stream_id IS NOT NULL;
ALTER TABLE write_commit_receipts ENABLE TRIGGER validate_write_commit_receipt_mutation;

CREATE OR REPLACE FUNCTION synchronize_write_commit_receipt()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        -- An existing terminal receipt alone conflicts with re-admission after redo is gone.
        -- The unique reservation makes this safe even across a concurrent retirement.
        INSERT INTO write_commit_receipts (
            query_id, tenant_id, catalog_name, table_name, write_mode, base_snapshot_id,
            commit_fingerprint, state, finalized_at_ms, copy_write, cdc_write, published_version, manifest_sha256,
            cdc_stream_id, cdc_source_epoch, cdc_offset_ranges, cdc_checkpoint_timestamp_ms)
        VALUES (NEW.query_id, NEW.tenant_id, NEW.catalog_name, NEW.table_name, NEW.write_mode,
            NEW.base_snapshot_id, NEW.commit_fingerprint, NEW.state,
            CASE WHEN NEW.state <> 'PENDING' THEN NEW.timestamp_ms END,
            NEW.copy_claim_key IS NOT NULL, NEW.cdc_stream_id IS NOT NULL,
            CASE WHEN NEW.state = 'COMMITTED' THEN NEW.published_version END,
            CASE WHEN NEW.state = 'COMMITTED' THEN NEW.manifest_sha256 END,
            NEW.cdc_stream_id, NEW.cdc_source_epoch, NEW.cdc_offset_ranges,
            CASE WHEN NEW.cdc_stream_id IS NOT NULL THEN NEW.timestamp_ms END);
    ELSIF NEW.state <> OLD.state THEN
        IF OLD.state <> 'PENDING' OR NEW.state NOT IN ('COMMITTED', 'ABORTED') THEN
            RAISE EXCEPTION 'Write receipt terminal outcome cannot be changed';
        END IF;
        UPDATE write_commit_receipts SET state = NEW.state,
            cdc_checkpoint_timestamp_ms = CASE WHEN NEW.cdc_stream_id IS NOT NULL THEN NEW.timestamp_ms END,
            finalized_at_ms = (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint,
            published_version = NEW.published_version, manifest_sha256 = NEW.manifest_sha256
        WHERE query_id = NEW.query_id AND commit_fingerprint = NEW.commit_fingerprint AND state = 'PENDING'
            AND tenant_id = NEW.tenant_id AND catalog_name = NEW.catalog_name AND table_name = NEW.table_name
            AND write_mode IS NOT DISTINCT FROM NEW.write_mode AND base_snapshot_id = NEW.base_snapshot_id
            AND copy_write = (NEW.copy_claim_key IS NOT NULL) AND cdc_write = (NEW.cdc_stream_id IS NOT NULL);
        IF NOT FOUND THEN
            RAISE EXCEPTION 'Write terminal receipt requires its exact pending identity';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION validate_write_commit_receipt_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NOT EXISTS (SELECT 1 FROM write_commit_journal w
                WHERE w.query_id = NEW.query_id AND w.commit_fingerprint = NEW.commit_fingerprint
                    AND w.state = NEW.state AND w.tenant_id = NEW.tenant_id
                    AND w.catalog_name = NEW.catalog_name AND w.table_name = NEW.table_name
                    AND w.write_mode IS NOT DISTINCT FROM NEW.write_mode
                    AND w.base_snapshot_id = NEW.base_snapshot_id
                    AND (w.copy_claim_key IS NOT NULL) = NEW.copy_write
                    AND (w.cdc_stream_id IS NOT NULL) = NEW.cdc_write
                    AND ROW(w.cdc_stream_id, w.cdc_source_epoch, w.cdc_offset_ranges,
                            CASE WHEN w.cdc_stream_id IS NOT NULL THEN w.timestamp_ms END)
                        IS NOT DISTINCT FROM ROW(NEW.cdc_stream_id, NEW.cdc_source_epoch,
                            NEW.cdc_offset_ranges, NEW.cdc_checkpoint_timestamp_ms)
                    AND (NEW.state = 'PENDING' OR
                        (w.published_version IS NOT DISTINCT FROM NEW.published_version
                            AND w.manifest_sha256 IS NOT DISTINCT FROM NEW.manifest_sha256))) THEN
            RAISE EXCEPTION 'Write receipt insertion requires its exact journal authority';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP <> 'UPDATE' OR OLD.state <> 'PENDING' OR NEW.state NOT IN ('COMMITTED', 'ABORTED') THEN
        RAISE EXCEPTION 'Write commit receipt is immutable';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM write_commit_journal w
            WHERE w.query_id = OLD.query_id AND w.commit_fingerprint = OLD.commit_fingerprint
                AND w.state = NEW.state
                AND (CASE WHEN w.cdc_stream_id IS NOT NULL THEN w.timestamp_ms END)
                        IS NOT DISTINCT FROM NEW.cdc_checkpoint_timestamp_ms
                AND w.published_version IS NOT DISTINCT FROM NEW.published_version
                AND w.manifest_sha256 IS NOT DISTINCT FROM NEW.manifest_sha256)
            OR ROW(OLD.query_id, OLD.tenant_id, OLD.catalog_name, OLD.table_name, OLD.write_mode,
                OLD.base_snapshot_id, OLD.commit_fingerprint, OLD.copy_write, OLD.cdc_write,
                OLD.cdc_stream_id, OLD.cdc_source_epoch, OLD.cdc_offset_ranges)
                IS DISTINCT FROM ROW(NEW.query_id, NEW.tenant_id, NEW.catalog_name, NEW.table_name,
                NEW.write_mode, NEW.base_snapshot_id, NEW.commit_fingerprint, NEW.copy_write, NEW.cdc_write,
                NEW.cdc_stream_id, NEW.cdc_source_epoch, NEW.cdc_offset_ranges) THEN
        RAISE EXCEPTION 'Write receipt mutation differs from its terminal journal';
    END IF;
    RETURN NEW;
END;
$$;

CREATE INDEX idx_write_receipt_cdc_checkpoint
    ON write_commit_receipts (tenant_id, cdc_stream_id, cdc_source_epoch,
            (state = 'PENDING') DESC, cdc_checkpoint_timestamp_ms DESC, query_id DESC)
    WHERE cdc_stream_id IS NOT NULL AND state IN ('PENDING', 'COMMITTED');

DROP INDEX idx_write_commit_cdc_checkpoint;
