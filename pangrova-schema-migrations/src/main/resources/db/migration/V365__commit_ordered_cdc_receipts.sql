-- The head of a CDC stream is a committed receipt. Broker offsets are only
-- comparable within a partition and acknowledgements can lag this transaction.
-- An older installation with unordered CDC commits cannot infer their order.
ALTER TABLE write_commit_receipts ADD COLUMN cdc_commit_ordinal BIGINT,
    ADD CONSTRAINT chk_cdc_commit_ordinal CHECK (
        cdc_commit_ordinal IS NULL OR (cdc_write AND state = 'COMMITTED' AND cdc_commit_ordinal > 0)
    );

-- Sequences alone do not order concurrent commits. Serialize only a single
-- tenant and stream incarnation before allocation, through commit or rollback.
-- CACHE 1 prevents different backend sessions from retaining earlier numbers.
CREATE SEQUENCE cdc_receipt_commit_order AS BIGINT CACHE 1;
CREATE FUNCTION order_committed_cdc_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.cdc_commit_ordinal IS NOT NULL THEN
        RAISE EXCEPTION 'A CDC commit ordinal cannot be supplied by the writer';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(jsonb_build_array(
        current_database(), TG_TABLE_SCHEMA, TG_TABLE_NAME, NEW.tenant_id,
        NEW.cdc_stream_id, NEW.cdc_source_epoch)::text, 0));
    NEW.cdc_commit_ordinal := nextval(format('%I.cdc_receipt_commit_order', TG_TABLE_SCHEMA)::regclass);
    RETURN NEW;
END;
$$;

CREATE TRIGGER cdc_receipt_commit_gate
    BEFORE INSERT OR UPDATE OF state ON write_commit_receipts
    FOR EACH ROW WHEN (NEW.cdc_write AND NEW.state = 'COMMITTED')
    EXECUTE FUNCTION order_committed_cdc_receipt();

DROP INDEX idx_write_receipt_cdc_checkpoint;
CREATE INDEX idx_write_receipt_cdc_checkpoint
    ON write_commit_receipts (tenant_id, cdc_stream_id, cdc_source_epoch,
            (state = 'PENDING') DESC, cdc_commit_ordinal DESC NULLS LAST, cdc_checkpoint_timestamp_ms DESC, query_id DESC)
    WHERE cdc_stream_id IS NOT NULL AND state IN ('PENDING', 'COMMITTED');
