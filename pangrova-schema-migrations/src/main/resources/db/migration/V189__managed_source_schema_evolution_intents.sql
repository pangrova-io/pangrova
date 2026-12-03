-- A published schema change needs both the accepted base schema and a distinct target.
-- This append-only requested transition does not reserve objects, publish a snapshot,
-- authorize writes, add a retention pin or change any existing publication bytes.
CREATE TABLE managed_source_schema_evolution_intents (
    execution_id TEXT PRIMARY KEY CHECK(length(execution_id) BETWEEN 1 AND 1024),
    catalog_name TEXT NOT NULL, catalog_incarnation TEXT NOT NULL,
    catalog_revision BIGINT NOT NULL CHECK(catalog_revision>0),
    tenant_id TEXT NOT NULL, schema_name TEXT NOT NULL, table_name TEXT NOT NULL,
    table_id TEXT NOT NULL, dataset_uri TEXT NOT NULL, generation BIGINT NOT NULL CHECK(generation>0),
    base_membership_id TEXT NOT NULL REFERENCES managed_source_publications(fingerprint),
    base_version BIGINT NOT NULL CHECK(base_version>0),
    base_revision BIGINT NOT NULL CHECK(base_revision>0),
    base_origin_catalog_revision BIGINT NOT NULL CHECK(base_origin_catalog_revision>0
        AND base_origin_catalog_revision<=catalog_revision),
    base_manifest_sha256 BYTEA NOT NULL CHECK(octet_length(base_manifest_sha256)=32),
    base_schema_sha256 BYTEA NOT NULL CHECK(octet_length(base_schema_sha256)=32),
    base_manifest_size BIGINT NOT NULL CHECK(base_manifest_size BETWEEN 1 AND 268435456),
    base_naming_scheme TEXT NOT NULL CHECK(base_naming_scheme IN ('V1','V2')),
    base_revision_scope_sha256 TEXT NOT NULL CHECK(base_revision_scope_sha256=''
        OR base_revision_scope_sha256 ~ '^[0-9a-f]{64}$'),
    base_payload_sha256 BYTEA NOT NULL CHECK(octet_length(base_payload_sha256)=32),
    target_version BIGINT NOT NULL CHECK(target_version=base_version+1),
    target_revision BIGINT NOT NULL CHECK(target_revision=base_revision+1),
    target_schema_sha256 BYTEA NOT NULL CHECK(octet_length(target_schema_sha256)=32
        AND target_schema_sha256<>base_schema_sha256),
    target_payload BYTEA NOT NULL CHECK(octet_length(target_payload) BETWEEN 1 AND 4194304),
    row_count BIGINT NOT NULL CHECK(row_count>=0),
    operation TEXT NOT NULL CHECK(operation='RENAME_COLUMN'),
    field_id INTEGER NOT NULL CHECK(field_id>=0),
    source_name TEXT NOT NULL CHECK(length(source_name) BETWEEN 1 AND 1024 AND btrim(source_name)<>''),
    target_name TEXT NOT NULL CHECK(length(target_name) BETWEEN 1 AND 1024 AND btrim(target_name)<>''
        AND target_name<>source_name),
    owner_id TEXT NOT NULL, owner_incarnation TEXT NOT NULL, owner_token BIGINT NOT NULL CHECK(owner_token>0),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE FUNCTION require_managed_source_schema_evolution_base() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    current_head managed_source_heads%ROWTYPE;
    accepted_base managed_source_publications%ROWTYPE;
BEGIN
    -- Same lock ordering as source reservation: execution owner, head, accepted membership.
    IF NOT EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=NEW.execution_id
        AND a.owner_id=NEW.owner_id AND a.owner_incarnation=NEW.owner_incarnation
        AND a.fencing_token=NEW.owner_token AND a.expires_at>clock_timestamp()) THEN
        RAISE EXCEPTION 'Schema evolution intent requires its current execution owner';
    END IF;
    SELECT * INTO current_head FROM managed_source_heads h
        WHERE h.catalog_name=NEW.catalog_name AND h.catalog_incarnation=NEW.catalog_incarnation
          AND h.tenant_id=NEW.tenant_id AND h.schema_name=NEW.schema_name AND h.table_name=NEW.table_name
        FOR UPDATE;
    IF NOT FOUND OR current_head.table_id<>NEW.table_id OR current_head.dataset_uri<>NEW.dataset_uri
      OR current_head.generation<>NEW.generation OR current_head.revision<>NEW.base_revision
      OR current_head.visible_version<>NEW.base_version OR current_head.schema_sha256<>NEW.base_schema_sha256
      OR current_head.row_count<>NEW.row_count OR current_head.payload=NEW.target_payload
      OR sha256(current_head.payload)<>NEW.base_payload_sha256 THEN
        RAISE EXCEPTION 'Schema evolution intent requires the exact current source head';
    END IF;
    SELECT * INTO accepted_base FROM managed_source_publications p
        WHERE p.fingerprint=NEW.base_membership_id AND p.state='ACCEPTED'
        FOR SHARE;
    IF NOT FOUND OR accepted_base.catalog_name<>NEW.catalog_name
      OR accepted_base.catalog_incarnation<>NEW.catalog_incarnation
      OR accepted_base.catalog_revision<>NEW.base_origin_catalog_revision
      OR accepted_base.tenant_id<>NEW.tenant_id OR accepted_base.schema_name<>NEW.schema_name
      OR accepted_base.table_name<>NEW.table_name OR accepted_base.table_id<>NEW.table_id
      OR accepted_base.dataset_uri<>NEW.dataset_uri OR accepted_base.generation<>NEW.generation
      OR accepted_base.published_version<>NEW.base_version OR accepted_base.base_revision+1<>NEW.base_revision
      OR accepted_base.schema_sha256<>NEW.base_schema_sha256
      OR accepted_base.manifest_sha256 IS DISTINCT FROM NEW.base_manifest_sha256
      OR accepted_base.manifest_size IS DISTINCT FROM NEW.base_manifest_size
      OR accepted_base.naming_scheme IS DISTINCT FROM NEW.base_naming_scheme
      OR COALESCE(accepted_base.exact_revision_scope_sha256,'')<>NEW.base_revision_scope_sha256
      OR accepted_base.row_count IS DISTINCT FROM NEW.row_count
      OR accepted_base.payload IS DISTINCT FROM current_head.payload THEN
        RAISE EXCEPTION 'Schema evolution intent requires the exact accepted base membership';
    END IF;
    IF EXISTS (SELECT 1 FROM managed_source_publications p
        WHERE p.catalog_name=NEW.catalog_name AND p.catalog_incarnation=NEW.catalog_incarnation
          AND p.tenant_id=NEW.tenant_id AND p.table_id=NEW.table_id AND p.generation=NEW.generation
          AND p.state IN ('PREPARING','PREPARED')) THEN
        RAISE EXCEPTION 'Schema evolution intent cannot cross an unpublished source candidate';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_source_schema_evolution_intent_base BEFORE INSERT ON managed_source_schema_evolution_intents
    FOR EACH ROW EXECUTE FUNCTION require_managed_source_schema_evolution_base();

CREATE FUNCTION retain_managed_source_schema_evolution_intent() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Schema evolution intent history is immutable';
END;
$$;
CREATE TRIGGER retain_managed_source_schema_evolution_intents BEFORE UPDATE OR DELETE
    ON managed_source_schema_evolution_intents
    FOR EACH ROW EXECUTE FUNCTION retain_managed_source_schema_evolution_intent();
CREATE TRIGGER retain_managed_source_schema_evolution_intent_truncate BEFORE TRUNCATE
    ON managed_source_schema_evolution_intents
    FOR EACH STATEMENT EXECUTE FUNCTION retain_managed_source_schema_evolution_intent();
