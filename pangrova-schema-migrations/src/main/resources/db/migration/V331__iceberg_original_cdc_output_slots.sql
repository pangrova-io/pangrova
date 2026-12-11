-- Keep V156 original task evidence, V192 physical custody and the original CDC journal.
-- The qualified single-range RowDelta has at most two immutable outputs: DATA=0, POSITION_DELETE=1.
ALTER TABLE write_commit_reserved_objects ADD COLUMN issued_slot INTEGER,
    DROP CONSTRAINT write_reserved_issued_identity,
    ADD CONSTRAINT write_reserved_issued_identity CHECK (
        (issued_event IS NULL AND issued_slot IS NULL)
        OR (issued_event IS NOT NULL AND
            ((issued_slot IS NULL AND issued_event=reservation)
            OR (issued_slot IS NOT NULL AND issued_slot IN (0,1) AND issued_event<>reservation))));
DROP INDEX write_reserved_issued_event;
CREATE UNIQUE INDEX write_reserved_issued_event ON write_commit_reserved_objects(issued_event)
    WHERE issued_event IS NOT NULL AND issued_slot IS NULL;
CREATE UNIQUE INDEX write_reserved_cdc_issued_slot ON write_commit_reserved_objects(issued_event,issued_slot)
    WHERE issued_event IS NOT NULL AND issued_slot IS NOT NULL;

-- This is only the existing original journal identity, not a new checkpoint, lease or state.
CREATE FUNCTION iceberg_original_cdc_write(w write_commit_journal) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
    SELECT COALESCE((w).write_mode='MERGE' AND (w).base_snapshot_id>0
        AND (w).cdc_stream_id IS NOT NULL AND (w).cdc_source_epoch IS NOT NULL
        AND (w).cdc_source_provider IS NOT NULL AND (w).cdc_source_incarnation IS NOT NULL
        AND jsonb_typeof((w).cdc_offset_ranges)='array'
        AND jsonb_array_length((w).cdc_offset_ranges)=1,false);
$$;

CREATE OR REPLACE FUNCTION guard_write_reserved_object() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'Physical write reservation evidence has no deletion authority';
    END IF;
    IF EXISTS(SELECT 1 FROM iceberg_object_owners o
              WHERE o.fingerprint=CASE WHEN TG_OP='INSERT' THEN NEW.fingerprint ELSE OLD.fingerprint END
                AND o.compaction_fingerprint=o.fingerprint) THEN
        PERFORM require_iceberg_compaction_final_metadata(NEW);
        IF TG_OP='INSERT' THEN
            IF NEW.state<>'RESERVED' OR NEW.object_version IS NOT NULL THEN
                RAISE EXCEPTION 'Final Iceberg metadata requires its original reservation before submission';
            END IF;
        ELSIF (to_jsonb(NEW)-ARRAY['state','object_version']) IS DISTINCT FROM
              (to_jsonb(OLD)-ARRAY['state','object_version'])
            OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED')
                OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
                OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND NEW.object_version=OLD.object_version))
        THEN RAISE EXCEPTION 'Invalid original Iceberg final metadata transition'; END IF;
        RETURN NEW;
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
                   AND ((NEW.issued_slot IS NULL
                         AND NOT(i.physical_write_allocation ? 'outputLocations')
                         AND i.physical_write_allocation->>'objectLocation'=NEW.uri)
                     OR (NEW.issued_slot IN (0,1) AND iceberg_original_cdc_write(w)
                         AND physical_write_output_locations_valid(i.physical_write_allocation)
                         AND jsonb_array_length(i.physical_write_allocation->'outputLocations')=2
                         AND (i.physical_write_allocation->'outputLocations')->>NEW.issued_slot=NEW.uri))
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
           NEW.uri,NEW.object_key,NEW.bytes,NEW.sha256,NEW.issued_event,NEW.issued_slot)
        IS DISTINCT FROM ROW(OLD.reservation,OLD.fingerprint,OLD.execution_id,OLD.tenant_id,OLD.catalog_name,
           OLD.catalog_incarnation,OLD.catalog_revision,OLD.schema_name,OLD.table_name,OLD.control_table_id,
           OLD.format_table_uuid,OLD.base_snapshot,OLD.provider,OLD.storage_scope,OLD.table_root,
           OLD.uri,OLD.object_key,OLD.bytes,OLD.sha256,OLD.issued_event,OLD.issued_slot)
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

CREATE OR REPLACE FUNCTION guard_iceberg_catalog_publication() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN RAISE EXCEPTION 'Iceberg accepted publication evidence is immutable'; END IF;
    IF EXISTS (
        SELECT 1 FROM write_commit_reserved_objects n
        JOIN write_commit_reserved_objects b ON b.reservation=NEW.base_slot
        JOIN write_commit_journal w ON w.commit_fingerprint=n.fingerprint
        WHERE n.reservation=NEW.metadata_slot AND n.fingerprint=NEW.fingerprint
          AND n.state='VERIFIED' AND b.state='VERIFIED'
          AND n.control_table_id=b.control_table_id AND n.format_table_uuid=b.format_table_uuid
          AND n.catalog_name=b.catalog_name AND n.catalog_incarnation=b.catalog_incarnation
          AND n.catalog_revision=b.catalog_revision AND n.schema_name=b.schema_name AND n.table_name=b.table_name
          AND n.provider=b.provider AND n.storage_scope=b.storage_scope AND n.table_root=b.table_root
          AND w.state='PENDING' AND w.publication_started
          AND (w.write_mode='INSERT' OR (w.write_mode='OVERWRITE'
                                        AND NEW.parent_fingerprint IS NOT NULL AND n.base_snapshot>0)
               OR (iceberg_original_cdc_write(w) AND NEW.parent_fingerprint IS NOT NULL
                   AND n.base_snapshot>0 AND n.issued_event IS NULL
                   AND 1=(SELECT count(DISTINCT s.issued_event) FROM write_commit_reserved_objects s
                           WHERE s.fingerprint=NEW.fingerprint AND s.issued_slot IS NOT NULL)
                   AND NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects s
                       WHERE s.fingerprint=NEW.fingerprint AND s.issued_event IS NOT NULL
                         AND (s.issued_slot IS NULL OR s.state<>'VERIFIED'))))
          AND ((NEW.parent_fingerprint IS NULL AND n.base_snapshot=-1 AND b.fingerprint=n.fingerprint)
            OR EXISTS (SELECT 1 FROM iceberg_catalog_publications p
                       WHERE p.fingerprint=NEW.parent_fingerprint AND p.metadata_slot=NEW.base_slot
                         AND p.snapshot_id=n.base_snapshot AND p.sequence_number=NEW.sequence_number-1))
    ) THEN RETURN NEW; END IF;
    PERFORM require_iceberg_compaction_publication(NEW);
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION verify_iceberg_catalog_publication_atomic() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    n write_commit_reserved_objects%ROWTYPE;
    b write_commit_reserved_objects%ROWTYPE;
    pointer_matches INTEGER;
BEGIN
    SELECT * INTO STRICT n FROM write_commit_reserved_objects WHERE reservation=NEW.metadata_slot;
    SELECT * INTO STRICT b FROM write_commit_reserved_objects WHERE reservation=NEW.base_slot;
    IF NOT EXISTS (
        SELECT 1 FROM write_commit_receipts r WHERE r.commit_fingerprint=NEW.fingerprint
          AND r.state='COMMITTED' AND r.published_version=NEW.snapshot_id
          AND r.manifest_sha256=NEW.membership_sha256
    ) AND NOT EXISTS (
        SELECT 1 FROM iceberg_compaction_admissions a
        JOIN table_control_maintenance_run r ON r.run_id=a.run_id
        WHERE a.fingerprint=NEW.fingerprint AND iceberg_compaction_terminal_matches(NEW,r)
    ) THEN RAISE EXCEPTION 'Iceberg exact closure and terminal authority must commit together'; END IF;
    IF NEW.member_count<>(SELECT count(*) FROM iceberg_catalog_publication_members m
                              WHERE m.fingerprint=NEW.fingerprint)
      OR NOT EXISTS (SELECT 1 FROM iceberg_catalog_publication_members m
                        WHERE m.fingerprint=NEW.fingerprint AND m.reservation=NEW.metadata_slot)
    THEN RAISE EXCEPTION 'Iceberg exact closure and journal must commit together'; END IF;
    IF EXISTS (SELECT 1 FROM write_commit_journal w
               WHERE w.commit_fingerprint=NEW.fingerprint AND iceberg_original_cdc_write(w))
        AND EXISTS (SELECT 1 FROM write_commit_reserved_objects s
            WHERE s.fingerprint=NEW.fingerprint AND s.issued_slot IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM iceberg_catalog_publication_members m
                WHERE m.fingerprint=NEW.fingerprint AND m.reservation=s.reservation))
    THEN RAISE EXCEPTION 'Iceberg CDC exact publication must include each verified original output'; END IF;
    EXECUTE format('SELECT count(*) FROM %I.iceberg_tables WHERE catalog_name=$1 AND table_namespace=$2 '
                   'AND table_name=$3 AND metadata_location=$4 AND previous_metadata_location=$5 '
                   'AND (iceberg_type=''TABLE'' OR iceberg_type IS NULL)', NEW.catalog_schema)
      INTO pointer_matches USING n.catalog_name,n.schema_name,n.table_name,n.uri,b.uri;
    IF pointer_matches<>1 THEN RAISE EXCEPTION 'Iceberg SDK pointer and journal must commit together'; END IF;
    RETURN NEW;
END;
$$;
