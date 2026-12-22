-- Extend the existing immutable physical write inventory; no new task or receipt table.
-- Old singleton fields and prior migration checksums remain intact.
CREATE FUNCTION physical_write_output_locations_valid(allocation jsonb) RETURNS boolean
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE locations jsonb;
BEGIN
    IF NOT (allocation ? 'outputLocations') THEN RETURN true; END IF;
    locations := allocation->'outputLocations';
    IF jsonb_typeof(locations) IS DISTINCT FROM 'array' THEN RETURN false; END IF;
    IF jsonb_array_length(locations) NOT BETWEEN 2 AND 256
        OR jsonb_typeof(allocation->'objectLocation') IS DISTINCT FROM 'string'
        OR locations->>0 IS DISTINCT FROM allocation->>'objectLocation' THEN RETURN false; END IF;
    RETURN NOT EXISTS (
        SELECT 1 FROM jsonb_array_elements(locations) member
        WHERE jsonb_typeof(member) IS DISTINCT FROM 'string'
            OR octet_length(member #>> '{}') NOT BETWEEN 1 AND 8192)
        AND jsonb_array_length(locations)=(SELECT count(DISTINCT member)
            FROM jsonb_array_elements(locations) member);
END;
$$;

ALTER TABLE task_state_journal DROP CONSTRAINT physical_write_requires_issuance,
    ADD CONSTRAINT physical_write_requires_issuance CHECK (physical_write_allocation IS NULL
        OR (admission_seal IS NOT NULL AND state='SCHEDULED' AND jsonb_typeof(physical_write_allocation)='object'
            AND physical_write_allocation ?& ARRAY['tenantId','provider','catalogName','catalogIncarnation',
                'catalogRevision','targetTable','outputHandleSha256','baseSnapshotId','writeId','generation',
                'objectLocation','allocationSha256']
            AND physical_write_allocation - ARRAY['tenantId','provider','catalogName','catalogIncarnation',
                'catalogRevision','targetTable','outputHandleSha256','baseSnapshotId','writeId','generation',
                'objectLocation','allocationSha256','outputLocations'] = '{}'::jsonb
            AND physical_write_output_locations_valid(physical_write_allocation)));
ALTER TABLE retired_physical_write_issuance ADD CONSTRAINT retired_physical_output_locations_valid
    CHECK (physical_write_output_locations_valid(physical_write_allocation));

-- The exact originating slot within an original issued set has independent version/verification.
-- Existing singleton adoption remains keyed by event and retains event=reservation.
ALTER TABLE paimon_reserved_append_objects ADD COLUMN issued_slot INTEGER,
    DROP CONSTRAINT paimon_append_issued_identity,
    ADD CONSTRAINT paimon_append_issued_identity CHECK (
        (issued_event IS NULL AND issued_slot IS NULL)
        OR (issued_event IS NOT NULL AND ((issued_slot IS NULL AND issued_event=reservation)
            OR (issued_slot IS NOT NULL AND issued_slot BETWEEN 0 AND 255))));
DROP INDEX paimon_append_issued_event;
CREATE UNIQUE INDEX paimon_append_issued_event ON paimon_reserved_append_objects(issued_event)
    WHERE issued_event IS NOT NULL AND issued_slot IS NULL;
CREATE UNIQUE INDEX paimon_append_issued_slot ON paimon_reserved_append_objects(issued_event,issued_slot)
    WHERE issued_event IS NOT NULL AND issued_slot IS NOT NULL;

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
                    AND ((NEW.issued_slot IS NULL
                            AND NOT (i.physical_write_allocation ? 'outputLocations')
                            AND i.physical_write_allocation->>'objectLocation'=NEW.uri)
                        OR (NEW.issued_slot IS NOT NULL
                            AND i.physical_write_allocation->'outputLocations'->>NEW.issued_slot=NEW.uri))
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
           NEW.provider,NEW.storage_scope,NEW.uri,NEW.object_key,NEW.bytes,NEW.sha256,NEW.issued_event,NEW.issued_slot)
        IS DISTINCT FROM ROW(OLD.reservation,OLD.fingerprint,OLD.table_uuid,OLD.branch,OLD.parent_revision,
           OLD.parent_snapshot,OLD.provider,OLD.storage_scope,OLD.uri,OLD.object_key,OLD.bytes,OLD.sha256,
           OLD.issued_event,OLD.issued_slot)
        OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED')
            OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
            OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND NEW.object_version=OLD.object_version))
    THEN
        RAISE EXCEPTION 'Illegal Paimon reserved object transition';
    END IF;
    RETURN NEW;
END;
$$;
