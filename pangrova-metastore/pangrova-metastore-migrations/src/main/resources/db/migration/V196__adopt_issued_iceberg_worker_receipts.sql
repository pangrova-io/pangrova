-- V156 is the immutable pre-dispatch allocation; V192 remains the only accepted physical slot ledger.
-- No post-PUT fake reservation/start and no backfill of older current-key versions.
ALTER TABLE write_commit_reserved_objects
    ADD COLUMN issued_event UUID,
    ADD CONSTRAINT write_reserved_issued_identity CHECK (issued_event IS NULL OR issued_event=reservation);
CREATE UNIQUE INDEX write_reserved_issued_event ON write_commit_reserved_objects(issued_event)
    WHERE issued_event IS NOT NULL;

CREATE OR REPLACE FUNCTION guard_write_reserved_object() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'Physical write reservation evidence has no deletion authority';
    END IF;
    IF TG_OP='INSERT' THEN
        IF NOT EXISTS (
            SELECT 1 FROM write_commit_journal w
            WHERE w.query_id=NEW.execution_id AND w.commit_fingerprint=NEW.fingerprint
              AND w.tenant_id=NEW.tenant_id AND w.catalog_name=NEW.catalog_name
              AND w.table_name=NEW.schema_name||'.'||NEW.table_name
              AND w.base_snapshot_id=NEW.base_snapshot AND w.state='PENDING' AND NOT w.publication_started
        ) THEN RAISE EXCEPTION 'Physical reservation requires its pending original write'; END IF;
        IF NEW.issued_event IS NULL THEN
            IF NEW.state<>'RESERVED' OR NEW.object_version IS NOT NULL THEN
                RAISE EXCEPTION 'Physical reservation requires its pending original write';
            END IF;
        ELSE
            IF NEW.state<>'ACKNOWLEDGED' OR NEW.object_version IS NULL OR NOT EXISTS (
                SELECT 1 FROM physical_write_issuance_inventory i
                JOIN write_commit_journal w ON w.query_id=i.query_id AND w.commit_fingerprint=NEW.fingerprint
                WHERE i.event_id=NEW.issued_event AND i.query_id=NEW.execution_id
                   AND i.coordinator_id=w.owner_id AND i.owner_incarnation=w.owner_incarnation
                   AND i.owner_fencing_token=w.execution_fencing_token
                   AND i.physical_write_allocation->>'provider'='iceberg'
                   AND i.physical_write_allocation->>'tenantId'=NEW.tenant_id
                   AND i.physical_write_allocation->>'catalogName'=NEW.catalog_name
                   AND i.physical_write_allocation->>'catalogIncarnation'=NEW.catalog_incarnation
                   AND i.physical_write_allocation->>'catalogRevision'=NEW.catalog_revision::text
                   AND i.physical_write_allocation->>'targetTable'=NEW.schema_name||'.'||NEW.table_name
                   AND i.physical_write_allocation->>'baseSnapshotId'=NEW.base_snapshot::text
                   AND i.physical_write_allocation->>'writeId'=NEW.execution_id
                   AND i.physical_write_allocation->>'objectLocation'=NEW.uri
                   AND (i.retired OR EXISTS (
                        SELECT 1 FROM task_state_journal t
                        WHERE t.query_id=i.query_id AND t.task_id=i.task_id AND t.worker_id=i.worker_id
                        AND t.coordinator_id=i.coordinator_id AND t.owner_incarnation=i.owner_incarnation
                        AND t.owner_fencing_token=i.owner_fencing_token AND t.state='FINISHED' AND t.report_sequence>0))
            ) THEN RAISE EXCEPTION 'Original Worker ACK requires its exact durable issued attempt'; END IF;
        END IF;
        RETURN NEW;
    END IF;
    IF ROW(NEW.reservation,NEW.fingerprint,NEW.execution_id,NEW.tenant_id,NEW.catalog_name,
           NEW.catalog_incarnation,NEW.catalog_revision,NEW.schema_name,NEW.table_name,NEW.control_table_id,
           NEW.format_table_uuid,NEW.base_snapshot,NEW.provider,NEW.storage_scope,NEW.table_root,
           NEW.uri,NEW.object_key,NEW.bytes,NEW.sha256,NEW.issued_event)
        IS DISTINCT FROM ROW(OLD.reservation,OLD.fingerprint,OLD.execution_id,OLD.tenant_id,OLD.catalog_name,
           OLD.catalog_incarnation,OLD.catalog_revision,OLD.schema_name,OLD.table_name,OLD.control_table_id,
           OLD.format_table_uuid,OLD.base_snapshot,OLD.provider,OLD.storage_scope,OLD.table_root,
           OLD.uri,OLD.object_key,OLD.bytes,OLD.sha256,OLD.issued_event)
        OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED' AND EXISTS (
                    SELECT 1 FROM write_commit_journal w
                    WHERE w.query_id=OLD.execution_id AND w.commit_fingerprint=OLD.fingerprint
                        AND w.state='PENDING' AND NOT w.publication_started))
            OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
            OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND NEW.object_version=OLD.object_version))
    THEN RAISE EXCEPTION 'Illegal physical write reservation transition'; END IF;
    RETURN NEW;
END;
$$;
