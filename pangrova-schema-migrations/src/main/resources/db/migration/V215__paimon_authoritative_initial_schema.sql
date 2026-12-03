-- Immutable SDK-authored initial declaration for the sole catalog-owned Paimon head.
-- A head without this declaration is not admitted by the authoritative create/append factory.
-- Existing evidence is not inferred from current filesystem schema objects.
CREATE TABLE paimon_catalog_initial_schemas (
    table_uuid UUID NOT NULL,
    branch TEXT NOT NULL CHECK (branch='main'),
    schema_id BIGINT NOT NULL CHECK (schema_id=0),
    schema_fingerprint TEXT NOT NULL CHECK (schema_fingerprint ~ '^[0-9a-f]{64}$'),
    schema_uri TEXT NOT NULL CHECK (octet_length(schema_uri) BETWEEN 1 AND 8192),
    schema_wire BYTEA NOT NULL CHECK (octet_length(schema_wire) BETWEEN 1 AND 4194304),
    schema_sha256 BYTEA NOT NULL CHECK (octet_length(schema_sha256)=32 AND schema_sha256=sha256(schema_wire)),
    PRIMARY KEY (table_uuid,branch),
    FOREIGN KEY (table_uuid,branch) REFERENCES paimon_catalog_heads(table_uuid,branch)
);
CREATE FUNCTION guard_paimon_catalog_initial_schema_insert() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE head paimon_catalog_heads%ROWTYPE;
BEGIN
    SELECT * INTO head FROM paimon_catalog_heads
        WHERE table_uuid=NEW.table_uuid AND branch=NEW.branch FOR UPDATE;
    IF NOT FOUND OR head.snapshot_id<>0 OR head.accepted_revision IS NOT NULL
       OR head.schema_id<>NEW.schema_id OR head.schema_fingerprint<>NEW.schema_fingerprint
       OR left(NEW.schema_uri,length(head.table_root)+1)<>head.table_root || '/' THEN
        RAISE EXCEPTION 'Paimon initial schema requires its exact unpublished catalog head';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER paimon_catalog_initial_schema_insert BEFORE INSERT ON paimon_catalog_initial_schemas
    FOR EACH ROW EXECUTE FUNCTION guard_paimon_catalog_initial_schema_insert();
CREATE TRIGGER paimon_catalog_initial_schema_immutable BEFORE UPDATE OR DELETE ON paimon_catalog_initial_schemas
    FOR EACH ROW EXECUTE FUNCTION reject_paimon_catalog_evidence_mutation();
