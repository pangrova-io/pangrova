-- Scalar builds already seal one physical source and attempt before touching a connector.
-- Retain the exact accepted publication on that same ledger instead of mutating an SDK tag.
ALTER TABLE index_scalar_snapshot_pins ADD COLUMN iceberg_fingerprint VARCHAR(64)
    REFERENCES iceberg_catalog_publications(fingerprint);
CREATE INDEX iceberg_scalar_active_publication ON index_scalar_snapshot_pins(iceberg_fingerprint)
    WHERE iceberg_fingerprint IS NOT NULL AND state<>'RELEASED';

CREATE FUNCTION guard_iceberg_scalar_pin() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        IF OLD.iceberg_fingerprint IS NOT NULL AND OLD.state<>'RELEASED' THEN
            RAISE EXCEPTION 'A live Iceberg scalar publication is still retained';
        END IF;
        RETURN OLD;
    END IF;
    IF TG_OP='UPDATE' AND OLD.iceberg_fingerprint IS NOT NULL THEN
        IF (NEW.index_id,NEW.generation,NEW.attempt_owner,NEW.tenant_id,NEW.catalog_name,NEW.schema_name,
            NEW.table_name,NEW.source_snapshot,NEW.physical_owner_identity,NEW.iceberg_fingerprint)
            IS DISTINCT FROM
           (OLD.index_id,OLD.generation,OLD.attempt_owner,OLD.tenant_id,OLD.catalog_name,OLD.schema_name,
            OLD.table_name,OLD.source_snapshot,OLD.physical_owner_identity,OLD.iceberg_fingerprint)
           OR (NEW.state<>OLD.state AND (OLD.state,NEW.state) NOT IN
              (('INTENDED','DRAINED'),('DRAINED','RELEASING'),('RELEASING','RELEASED'))) THEN
            RAISE EXCEPTION 'An Iceberg scalar hold must keep its original identity and release sequence';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.iceberg_fingerprint IS NULL THEN RETURN NEW; END IF;
    IF TG_OP<>'UPDATE' OR OLD.state<>'INTENDED' OR NEW.state<>'INTENDED'
       OR (to_jsonb(NEW)-'iceberg_fingerprint') IS DISTINCT FROM (to_jsonb(OLD)-'iceberg_fingerprint')
       OR NOT EXISTS (
           SELECT 1 FROM iceberg_catalog_publications a
           JOIN write_commit_reserved_objects s ON s.reservation=a.metadata_slot AND s.fingerprint=a.fingerprint
           JOIN table_control_registry t ON t.table_id=s.control_table_id
           JOIN catalog_definitions d ON d.name=s.catalog_name AND d.incarnation_id=s.catalog_incarnation
               AND d.revision=s.catalog_revision AND d.state='ACTIVE' AND d.provider='iceberg'
           JOIN index_build_claims c ON c.index_id=NEW.index_id AND c.generation=NEW.generation
               AND c.owner_id=NEW.attempt_owner
           LEFT JOIN write_commit_receipts w ON w.commit_fingerprint=a.fingerprint
           LEFT JOIN iceberg_compaction_admissions m ON m.fingerprint=a.fingerprint
           LEFT JOIN table_control_maintenance_run r ON r.run_id=m.run_id
           WHERE a.fingerprint=NEW.iceberg_fingerprint AND a.snapshot_id::text=NEW.source_snapshot
             AND s.state='VERIFIED' AND s.tenant_id=NEW.tenant_id AND s.catalog_name=NEW.catalog_name
             AND s.schema_name=NEW.schema_name AND s.table_name=NEW.table_name
             AND t.state='ACTIVE' AND t.format='ICEBERG' AND t.ownership_mode='MANAGED'
             AND t.format_location=s.table_root AND t.format_table_uuid=s.format_table_uuid::text
             AND t.catalog_incarnation_id=s.catalog_incarnation AND t.catalog_revision=s.catalog_revision
             AND NEW.physical_owner_identity=encode(sha256(convert_to(s.format_table_uuid::text,'UTF8')
                 ||decode('00','hex')||convert_to(s.table_root,'UTF8')||decode('00454d505459','hex')),'hex')
             AND ((w.state='COMMITTED' AND w.published_version=a.snapshot_id AND w.manifest_sha256=a.membership_sha256)
                  OR (r.run_id IS NOT NULL AND iceberg_compaction_terminal_matches(a,r)))
       ) THEN RAISE EXCEPTION 'Iceberg scalar pin requires its exact attempt and accepted publication'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER iceberg_scalar_pin_guard BEFORE INSERT OR UPDATE OR DELETE ON index_scalar_snapshot_pins
    FOR EACH ROW EXECUTE FUNCTION guard_iceberg_scalar_pin();
