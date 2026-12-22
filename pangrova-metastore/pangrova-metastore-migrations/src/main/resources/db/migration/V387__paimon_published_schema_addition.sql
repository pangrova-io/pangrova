-- A schema declaration is not a new SDK data snapshot. Retain the published revision
-- until the first writer seals schema-1 in a successor with its own V383 receipt.
CREATE OR REPLACE FUNCTION guard_paimon_catalog_head_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND OLD.schema_id=0 AND NEW.schema_id=1 AND OLD.snapshot_id>0 THEN
        IF OLD.table_root NOT LIKE 's3://%' OR OLD.reference_revision IS DISTINCT FROM OLD.accepted_revision
           OR ROW(NEW.table_uuid,NEW.branch,NEW.catalog_name,NEW.catalog_incarnation,NEW.catalog_revision,
                  NEW.tenant_id,NEW.schema_name,NEW.table_name,NEW.storage_namespace,NEW.table_root,
                  NEW.reference_revision,NEW.accepted_revision,NEW.snapshot_id)
              IS DISTINCT FROM
              ROW(OLD.table_uuid,OLD.branch,OLD.catalog_name,OLD.catalog_incarnation,OLD.catalog_revision,
                  OLD.tenant_id,OLD.schema_name,OLD.table_name,OLD.storage_namespace,OLD.table_root,
                  OLD.reference_revision,OLD.accepted_revision,OLD.snapshot_id)
           OR NOT EXISTS (
               SELECT 1 FROM paimon_unpublished_schema_additions s
               JOIN paimon_accepted_publication_inventory a USING(table_uuid,branch)
               JOIN paimon_publication_schema_receipts r ON r.fingerprint=a.fingerprint
               WHERE s.table_uuid=OLD.table_uuid AND s.branch=OLD.branch
                 AND a.selected_revision=OLD.reference_revision AND a.selected_snapshot=OLD.snapshot_id
                 AND a.schema_id=0 AND a.schema_fingerprint=OLD.schema_fingerprint
                 AND r.schema_uri=OLD.table_root || '/schema/schema-0'
                 AND s.parent_revision=OLD.reference_revision AND s.parent_fingerprint=OLD.schema_fingerprint
                 AND s.schema_fingerprint=NEW.schema_fingerprint
                 AND s.schema_uri=OLD.table_root || '/schema/schema-1'
                 AND NOT EXISTS (SELECT 1 FROM paimon_compaction_admissions c
                                 WHERE c.parent_fingerprint=a.fingerprint)
           ) OR EXISTS (
               SELECT 1 FROM paimon_catalog_preparations p WHERE p.table_uuid=OLD.table_uuid
                 AND p.branch=OLD.branch AND p.parent_revision=OLD.reference_revision
           ) OR EXISTS (
               SELECT 1 FROM write_commit_receipts w WHERE w.tenant_id=OLD.tenant_id AND w.catalog_name=OLD.catalog_name
                 AND w.table_name=OLD.schema_name || '.' || OLD.table_name AND w.state='PENDING'
           ) THEN RAISE EXCEPTION 'Paimon ADD COLUMN requires the exact idle accepted parent'; END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='UPDATE' AND OLD.schema_id=0 AND NEW.schema_id=1 THEN
        IF OLD.snapshot_id<>0 OR NEW.snapshot_id<>0 OR OLD.accepted_revision IS NOT NULL
           OR NEW.accepted_revision IS NOT NULL OR OLD.table_root NOT LIKE 's3://%'
           OR ROW(NEW.table_uuid,NEW.branch,NEW.catalog_name,NEW.catalog_incarnation,NEW.catalog_revision,
                  NEW.tenant_id,NEW.schema_name,NEW.table_name,NEW.storage_namespace,NEW.table_root)
              IS DISTINCT FROM
              ROW(OLD.table_uuid,OLD.branch,OLD.catalog_name,OLD.catalog_incarnation,OLD.catalog_revision,
                  OLD.tenant_id,OLD.schema_name,OLD.table_name,OLD.storage_namespace,OLD.table_root)
           OR NOT EXISTS (
               SELECT 1 FROM paimon_unpublished_schema_additions s
               JOIN paimon_catalog_initial_schemas i USING(table_uuid,branch)
               WHERE s.table_uuid=OLD.table_uuid AND s.branch=OLD.branch
                 AND i.schema_fingerprint=OLD.schema_fingerprint AND s.parent_fingerprint=i.schema_fingerprint
                 AND s.parent_revision=OLD.reference_revision AND s.reference_revision=NEW.reference_revision
                 AND s.schema_fingerprint=NEW.schema_fingerprint
                 AND s.schema_uri=OLD.table_root || '/schema/schema-1'
           ) OR EXISTS (
               SELECT 1 FROM paimon_catalog_preparations p WHERE p.table_uuid=OLD.table_uuid AND p.branch=OLD.branch
           ) OR EXISTS (
               SELECT 1 FROM write_commit_receipts w WHERE w.tenant_id=OLD.tenant_id AND w.catalog_name=OLD.catalog_name
                 AND w.table_name=OLD.schema_name || '.' || OLD.table_name AND w.state='PENDING'
           ) THEN RAISE EXCEPTION 'Paimon schema addition requires its exact idle unpublished root'; END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Catalog root ownership cannot be released without a retirement protocol'; END IF;
    IF ROW(NEW.table_uuid,NEW.branch,NEW.catalog_name,NEW.catalog_incarnation,NEW.catalog_revision,NEW.tenant_id,
           NEW.schema_name,NEW.table_name,NEW.storage_namespace,NEW.table_root,NEW.schema_id,NEW.schema_fingerprint)
       IS DISTINCT FROM
       ROW(OLD.table_uuid,OLD.branch,OLD.catalog_name,OLD.catalog_incarnation,OLD.catalog_revision,OLD.tenant_id,
           OLD.schema_name,OLD.table_name,OLD.storage_namespace,OLD.table_root,OLD.schema_id,OLD.schema_fingerprint)
       OR NEW.snapshot_id<>OLD.snapshot_id+1 OR NEW.reference_revision=OLD.reference_revision
       OR NEW.accepted_revision IS DISTINCT FROM NEW.reference_revision OR NOT EXISTS (
          SELECT 1 FROM paimon_catalog_publications WHERE table_uuid=OLD.table_uuid AND branch=OLD.branch
            AND parent_revision=OLD.reference_revision AND parent_snapshot=OLD.snapshot_id
            AND reference_revision=NEW.reference_revision AND snapshot_id=NEW.snapshot_id
       ) THEN RAISE EXCEPTION 'Paimon catalog head requires its exact accepted successor'; END IF;
    RETURN NEW;
END;
$$;

-- Inserting the authorized SDK result and advancing its exact head are indivisible.
CREATE OR REPLACE FUNCTION advance_paimon_unpublished_schema() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE paimon_catalog_heads SET reference_revision=CASE WHEN snapshot_id=0 THEN NEW.reference_revision ELSE NEW.parent_revision END,
        schema_id=NEW.schema_id,schema_fingerprint=NEW.schema_fingerprint
    WHERE table_uuid=NEW.table_uuid AND branch=NEW.branch AND reference_revision=NEW.parent_revision
        AND schema_id=0 AND schema_fingerprint=NEW.parent_fingerprint;
    IF NOT FOUND THEN RAISE EXCEPTION 'Paimon schema parent is no longer current'; END IF;
    RETURN NEW;
END;
$$;

-- When the manifest still references old data, its schema must be the same exact
-- immutable object used by the parent. A compacted successor may discard it.
CREATE FUNCTION guard_paimon_added_schema_members() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    earlier paimon_publication_schema_receipts%ROWTYPE;
    carried paimon_catalog_members%ROWTYPE;
BEGIN
    SELECT r.* INTO earlier FROM paimon_unpublished_schema_additions s
      JOIN paimon_publication_schema_receipts r ON r.table_uuid=s.table_uuid AND r.branch=s.branch
        AND r.selected_revision=s.parent_revision AND r.schema_id=0
        AND r.schema_fingerprint=s.parent_fingerprint
      WHERE s.table_uuid=NEW.table_uuid AND s.branch=NEW.branch;
    IF NOT FOUND THEN RETURN NEW; END IF;
    SELECT * INTO carried FROM paimon_catalog_members WHERE fingerprint=NEW.fingerprint
        AND md5(uri)=md5(earlier.schema_uri) AND uri=earlier.schema_uri;
    IF FOUND THEN
        IF carried.object_version<>earlier.object_version OR carried.bytes<>octet_length(earlier.schema_wire)
           OR carried.sha256<>earlier.schema_sha256 THEN
            RAISE EXCEPTION 'Paimon historical schema differs from original accepted membership';
        END IF;
    ELSIF NEW.parent_revision=earlier.selected_revision THEN
        RAISE EXCEPTION 'First Paimon append after ADD COLUMN lost its original schema';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER paimon_added_schema_members BEFORE INSERT ON paimon_catalog_publications
    FOR EACH ROW EXECUTE FUNCTION guard_paimon_added_schema_members();
