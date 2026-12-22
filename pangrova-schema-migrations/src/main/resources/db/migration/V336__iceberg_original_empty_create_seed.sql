-- Original empty Iceberg CREATE uses the existing compact DDL journal and V192 singleton.
-- No new catalog state, table, object authority or positive snapshot is introduced.
CREATE FUNCTION iceberg_original_initial_seed(s write_commit_reserved_objects) RETURNS boolean
LANGUAGE sql STABLE AS $$
    SELECT s.state='VERIFIED' AND s.base_snapshot=-1 AND s.issued_event IS NULL AND s.issued_slot IS NULL
      AND s.object_version IS NOT NULL AND EXISTS (
        SELECT 1 FROM write_commit_receipts w
        WHERE w.query_id=s.execution_id AND w.commit_fingerprint=s.fingerprint
          AND w.tenant_id=s.tenant_id AND w.catalog_name=s.catalog_name
          AND w.table_name=s.schema_name||'.'||s.table_name AND w.write_mode='CREATE_TABLE'
          AND w.base_snapshot_id=-1 AND w.state='COMMITTED' AND NOT w.copy_write AND NOT w.cdc_write
          AND w.published_version IS NULL AND w.manifest_sha256 IS NULL
          AND 1=(SELECT count(*) FROM write_commit_reserved_objects original
                 WHERE original.fingerprint=s.fingerprint)
      )
$$;

-- The original isolated creation is never promoted by an ordinary observation or registration.
-- Its exact terminal receipt must precede the single original ACTIVE transition in the same transaction.
CREATE FUNCTION guard_original_iceberg_create_control() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state='QUARANTINED' AND EXISTS (
        SELECT 1 FROM write_commit_reserved_objects s
        JOIN write_commit_receipts w ON w.commit_fingerprint=s.fingerprint
        WHERE s.control_table_id=OLD.table_id AND w.write_mode='CREATE_TABLE'
    ) THEN
        IF TG_OP='DELETE' THEN
            RAISE EXCEPTION 'Original isolated Iceberg CREATE cannot discard its custody';
        END IF;
        IF NEW.state<>'ACTIVE' OR NEW.metadata_revision<>OLD.metadata_revision+1
            OR (to_jsonb(NEW)-ARRAY['state','metadata_revision','updated_at'])
                IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['state','metadata_revision','updated_at'])
            OR NOT EXISTS (
                SELECT 1 FROM write_commit_reserved_objects s
                WHERE s.control_table_id=OLD.table_id AND iceberg_original_initial_seed(s)
            ) THEN
            RAISE EXCEPTION 'Original isolated Iceberg CREATE activation lacks its exact terminal seed';
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER original_iceberg_create_control_owner
BEFORE UPDATE OR DELETE ON table_control_registry
FOR EACH ROW EXECUTE FUNCTION guard_original_iceberg_create_control();

-- Initial SDK pointer, terminal receipt and original stable registration must become visible atomically.
CREATE FUNCTION verify_original_iceberg_create_atomic() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    s write_commit_reserved_objects%ROWTYPE;
    catalog_schema TEXT;
    pointer_matches INTEGER;
BEGIN
    SELECT * INTO STRICT s FROM write_commit_reserved_objects
        WHERE fingerprint=NEW.commit_fingerprint;
    IF NOT iceberg_original_initial_seed(s) OR NOT EXISTS (
        SELECT 1 FROM table_control_registry t
        JOIN table_control_name_reservation n ON n.table_id=t.table_id
        WHERE t.table_id=s.control_table_id AND t.state='ACTIVE' AND t.ownership_mode='MANAGED'
          AND t.provenance='CREATED' AND t.metadata_revision=2 AND t.format='ICEBERG'
          AND t.format_table_uuid=s.format_table_uuid::text AND t.format_location=s.table_root
          AND t.catalog_name=s.catalog_name AND t.catalog_incarnation_id=s.catalog_incarnation
          AND t.catalog_revision=s.catalog_revision AND t.schema_name=s.schema_name AND t.table_name=s.table_name
          AND n.catalog_name=t.catalog_name AND n.schema_name=t.schema_name AND n.table_name=t.table_name
    ) THEN
        RAISE EXCEPTION 'Initial Iceberg CREATE receipt and original registration must commit together';
    END IF;
    SELECT properties->>'jdbc.currentSchema' INTO STRICT catalog_schema FROM catalog_definitions
        WHERE name=s.catalog_name AND incarnation_id=s.catalog_incarnation AND revision=s.catalog_revision
          AND state='ACTIVE' AND provider='iceberg';
    IF catalog_schema IS NULL OR catalog_schema!~'^[a-z_][a-z0-9_]{0,62}$' THEN
        RAISE EXCEPTION 'Initial Iceberg CREATE has no exact SDK catalog route';
    END IF;
    EXECUTE format('SELECT count(*) FROM %I.iceberg_tables WHERE catalog_name=$1 AND table_namespace=$2 '
                   'AND table_name=$3 AND metadata_location=$4 AND previous_metadata_location IS NULL '
                   'AND (iceberg_type=''TABLE'' OR iceberg_type IS NULL)', catalog_schema)
        INTO pointer_matches USING s.catalog_name,s.schema_name,s.table_name,s.uri;
    IF pointer_matches<>1 THEN
        RAISE EXCEPTION 'Initial Iceberg SDK pointer and original CREATE receipt must commit together';
    END IF;
    RETURN NEW;
END;
$$;
CREATE CONSTRAINT TRIGGER original_iceberg_create_atomic_terminal
AFTER INSERT OR UPDATE ON write_commit_receipts
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
WHEN (NEW.write_mode='CREATE_TABLE' AND NEW.state='COMMITTED')
EXECUTE FUNCTION verify_original_iceberg_create_atomic();

-- First actual INSERT may inherit exactly its prior original committed empty metadata seed.
-- Existing single-fingerprint initial, retained positive parents, CDC and COMPACT remain unchanged.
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
          AND ((w.write_mode='INSERT' AND NOT iceberg_original_cdc_write(w)) OR (w.write_mode='OVERWRITE'
                                        AND NEW.parent_fingerprint IS NOT NULL AND n.base_snapshot>0)
               OR (iceberg_original_cdc_write(w) AND NEW.parent_fingerprint IS NOT NULL
                   AND n.base_snapshot>0 AND n.issued_event IS NULL
                   AND 1=(SELECT count(DISTINCT s.issued_event) FROM write_commit_reserved_objects s
                           WHERE s.fingerprint=NEW.fingerprint AND s.issued_slot IS NOT NULL)
                   AND NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects s
                       WHERE s.fingerprint=NEW.fingerprint AND s.issued_event IS NOT NULL
                         AND (s.issued_slot IS NULL OR s.state<>'VERIFIED'
                              OR (w.write_mode='INSERT' AND s.issued_slot<>0)))
                   AND (w.write_mode='MERGE' OR 1=(SELECT count(*) FROM write_commit_reserved_objects s
                           WHERE s.fingerprint=NEW.fingerprint AND s.issued_event IS NOT NULL))))
          AND ((NEW.parent_fingerprint IS NULL AND n.base_snapshot=-1 AND b.fingerprint=n.fingerprint)
            OR (NEW.parent_fingerprint IS NULL AND n.base_snapshot=-1 AND NEW.sequence_number=1
                AND w.write_mode='INSERT' AND NOT iceberg_original_cdc_write(w)
                AND n.tenant_id=b.tenant_id AND iceberg_original_initial_seed(b))
            OR EXISTS (SELECT 1 FROM iceberg_catalog_publications p
                       WHERE p.fingerprint=NEW.parent_fingerprint AND p.metadata_slot=NEW.base_slot
                         AND p.snapshot_id=n.base_snapshot AND p.sequence_number=NEW.sequence_number-1))
    ) THEN RETURN NEW; END IF;
    PERFORM require_iceberg_compaction_publication(NEW);
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION guard_iceberg_catalog_publication_member() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN RAISE EXCEPTION 'Iceberg exact member evidence is immutable'; END IF;
    IF EXISTS (
        SELECT 1 FROM iceberg_catalog_publications a
        JOIN write_commit_journal w ON w.commit_fingerprint=a.fingerprint
        JOIN write_commit_reserved_objects s ON s.reservation=NEW.reservation
        WHERE a.fingerprint=NEW.fingerprint AND w.state='PENDING' AND w.publication_started
          AND s.state='VERIFIED'
          AND (s.fingerprint=a.fingerprint
              OR (a.parent_fingerprint IS NULL AND a.sequence_number=1 AND s.reservation=a.base_slot
                  AND iceberg_original_initial_seed(s))
              OR EXISTS (
                  SELECT 1 FROM iceberg_catalog_publication_members p
                  WHERE p.fingerprint=a.parent_fingerprint AND p.reservation=s.reservation))
    ) THEN RETURN NEW; END IF;
    IF NOT EXISTS (
        SELECT 1 FROM iceberg_catalog_publications a
        JOIN iceberg_compaction_admissions m ON m.fingerprint=a.fingerprint
        JOIN table_control_maintenance_run r ON r.run_id=m.run_id
        JOIN write_commit_reserved_objects s ON s.reservation=NEW.reservation
        JOIN write_commit_reserved_objects final_slot ON final_slot.reservation=a.metadata_slot
        WHERE a.fingerprint=NEW.fingerprint AND r.state='RUNNING'
          AND s.state='VERIFIED'
          AND (s.fingerprint=a.fingerprint OR EXISTS (
              SELECT 1 FROM iceberg_catalog_publication_members p
              WHERE p.fingerprint=a.parent_fingerprint AND p.reservation=s.reservation)
              OR iceberg_original_compaction_data_uuid(a.fingerprint,s.reservation)=final_slot.format_table_uuid)
    ) THEN RAISE EXCEPTION 'Iceberg member must inherit or originate in the same verified publication'; END IF;
    RETURN NEW;
END;
$$;
