-- V156 remains the original pre-dispatch identity, including immutable retired issuance.
-- An issued Worker acknowledgement is adopted into V183, not represented by a fabricated pre-PUT reservation.
ALTER TABLE paimon_reserved_append_objects
    ADD COLUMN issued_event UUID,
    ADD CONSTRAINT paimon_append_issued_identity CHECK (issued_event IS NULL OR issued_event=reservation);
CREATE UNIQUE INDEX paimon_append_issued_event ON paimon_reserved_append_objects(issued_event)
    WHERE issued_event IS NOT NULL;

CREATE OR REPLACE FUNCTION guard_paimon_reserved_object_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.issued_event IS NULL THEN
            IF NEW.state<>'RESERVED' OR NEW.object_version IS NOT NULL THEN
                RAISE EXCEPTION 'Paimon object must be reserved before physical submission';
            END IF;
        ELSE
            IF NEW.state<>'ACKNOWLEDGED' OR NEW.object_version IS NULL OR NOT EXISTS (
                SELECT 1 FROM physical_write_issuance_inventory i
                JOIN write_commit_journal w ON w.query_id=i.query_id AND w.commit_fingerprint=NEW.fingerprint
                JOIN paimon_catalog_heads h ON h.table_uuid=NEW.table_uuid AND h.branch=NEW.branch
                WHERE i.event_id=NEW.issued_event AND w.state='PENDING' AND w.published_version IS NULL
                    AND w.write_mode='INSERT' AND w.copy_claim_key IS NULL AND w.cdc_stream_id IS NULL
                    AND w.tenant_id=h.tenant_id AND w.catalog_name=h.catalog_name
                    AND w.table_name=h.schema_name||'.'||h.table_name
                    AND w.base_snapshot_id=CASE WHEN NEW.parent_snapshot=0 THEN -1 ELSE NEW.parent_snapshot END
                    AND h.reference_revision=NEW.parent_revision AND h.snapshot_id=NEW.parent_snapshot
                    AND h.storage_namespace=NEW.storage_scope
                    AND i.coordinator_id=w.owner_id AND i.owner_incarnation=w.owner_incarnation
                    AND i.owner_fencing_token=w.execution_fencing_token
                    AND i.physical_write_allocation->>'provider'='paimon'
                    AND i.physical_write_allocation->>'tenantId'=h.tenant_id
                    AND i.physical_write_allocation->>'catalogName'=h.catalog_name
                    AND i.physical_write_allocation->>'catalogIncarnation'=h.catalog_incarnation
                    AND i.physical_write_allocation->>'catalogRevision'=h.catalog_revision::text
                    AND i.physical_write_allocation->>'targetTable'=h.schema_name||'.'||h.table_name
                    AND i.physical_write_allocation->>'baseSnapshotId'=w.base_snapshot_id::text
                    AND i.physical_write_allocation->>'writeId'=w.query_id
                    AND i.physical_write_allocation->>'objectLocation'=NEW.uri
                    AND left(NEW.uri,length(h.table_root)+1)=h.table_root||'/'
                    AND (i.retired OR EXISTS (
                        SELECT 1 FROM task_state_journal t
                        WHERE t.query_id=i.query_id AND t.task_id=i.task_id AND t.worker_id=i.worker_id
                        AND t.coordinator_id=i.coordinator_id AND t.owner_incarnation=i.owner_incarnation
                        AND t.owner_fencing_token=i.owner_fencing_token AND t.state='FINISHED' AND t.report_sequence>0))
            ) THEN
                RAISE EXCEPTION 'Paimon Worker acknowledgement requires its exact durable original issuance';
            END IF;
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'Paimon submission uncertainty is retained; no deletion authority';
    END IF;
    IF ROW(NEW.reservation,NEW.fingerprint,NEW.table_uuid,NEW.branch,NEW.parent_revision,NEW.parent_snapshot,
           NEW.provider,NEW.storage_scope,NEW.uri,NEW.object_key,NEW.bytes,NEW.sha256,NEW.issued_event)
        IS DISTINCT FROM ROW(OLD.reservation,OLD.fingerprint,OLD.table_uuid,OLD.branch,OLD.parent_revision,
           OLD.parent_snapshot,OLD.provider,OLD.storage_scope,OLD.uri,OLD.object_key,OLD.bytes,OLD.sha256,
           OLD.issued_event)
        OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED')
            OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
            OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND NEW.object_version=OLD.object_version))
    THEN
        RAISE EXCEPTION 'Illegal Paimon reserved object transition';
    END IF;
    RETURN NEW;
END;
$$;
