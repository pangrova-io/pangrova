-- External registration is read-only ownership; it never creates managed publications or cleanup roots.
-- One namespace arbitrates managed CREATE and external registration atomically.
CREATE TABLE source_table_names (
    catalog_name TEXT NOT NULL, catalog_incarnation TEXT NOT NULL, tenant_id TEXT NOT NULL,
    schema_name TEXT NOT NULL, table_name TEXT NOT NULL,
    ownership TEXT NOT NULL CHECK(ownership IN ('MANAGED','EXTERNAL_READ_ONLY')),
    owner_id TEXT NOT NULL,
    PRIMARY KEY(catalog_name,catalog_incarnation,tenant_id,schema_name,table_name)
);
INSERT INTO source_table_names
    SELECT catalog_name,catalog_incarnation,tenant_id,schema_name,table_name,'MANAGED',table_id
    FROM managed_source_heads;

-- Preserve exact registration IDs after unregister; delayed registration retries cannot recreate them.
CREATE TABLE external_source_registration_ids (
    catalog_name TEXT NOT NULL, catalog_incarnation TEXT NOT NULL, tenant_id TEXT NOT NULL,
    registration_id TEXT NOT NULL, schema_name TEXT NOT NULL, table_name TEXT NOT NULL,
    released_at TIMESTAMPTZ,
    PRIMARY KEY(catalog_name,catalog_incarnation,tenant_id,registration_id)
);

CREATE TABLE external_source_registrations (
    catalog_name TEXT NOT NULL, catalog_incarnation TEXT NOT NULL, tenant_id TEXT NOT NULL,
    schema_name TEXT NOT NULL, table_name TEXT NOT NULL,
    registration_id TEXT NOT NULL, dataset_uri TEXT NOT NULL,
    source_version BIGINT NOT NULL CHECK(source_version>0),
    schema_sha256 BYTEA NOT NULL CHECK(octet_length(schema_sha256)=32),
    manifest_sha256 BYTEA NOT NULL CHECK(octet_length(manifest_sha256)=32),
    payload BYTEA NOT NULL CHECK(octet_length(payload) BETWEEN 1 AND 4194304),
    origin_revision BIGINT NOT NULL CHECK(origin_revision>0),
    PRIMARY KEY(catalog_name,catalog_incarnation,tenant_id,schema_name,table_name),
    UNIQUE(catalog_name,catalog_incarnation,tenant_id,registration_id),
    FOREIGN KEY(catalog_name,catalog_incarnation,tenant_id,schema_name)
        REFERENCES managed_source_schemas(catalog_name,catalog_incarnation,tenant_id,schema_name)
);

CREATE FUNCTION claim_source_table_name() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    kind TEXT;
    identity TEXT;
    current_kind TEXT;
    current_id TEXT;
BEGIN
    IF TG_TABLE_NAME = 'managed_source_heads' THEN
        kind := 'MANAGED';
        identity := NEW.table_id;
    ELSE
        kind := 'EXTERNAL_READ_ONLY';
        identity := NEW.registration_id;
    END IF;
    INSERT INTO source_table_names VALUES
        (NEW.catalog_name,NEW.catalog_incarnation,NEW.tenant_id,NEW.schema_name,NEW.table_name,kind,identity)
        ON CONFLICT DO NOTHING;
    SELECT ownership,owner_id INTO current_kind,current_id FROM source_table_names
        WHERE catalog_name=NEW.catalog_name AND catalog_incarnation=NEW.catalog_incarnation
          AND tenant_id=NEW.tenant_id AND schema_name=NEW.schema_name AND table_name=NEW.table_name
        FOR UPDATE;
    IF current_kind IS DISTINCT FROM kind OR current_id IS DISTINCT FROM identity THEN
        RAISE EXCEPTION 'Source table name is owned by another registration' USING ERRCODE='23505';
    END IF;
    RETURN NEW;
END;
$$;
CREATE FUNCTION release_source_table_name() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    kind TEXT;
    identity TEXT;
BEGIN
    IF TG_TABLE_NAME = 'managed_source_heads' THEN
        kind := 'MANAGED';
        identity := OLD.table_id;
    ELSE
        kind := 'EXTERNAL_READ_ONLY';
        identity := OLD.registration_id;
    END IF;
    DELETE FROM source_table_names
        WHERE catalog_name=OLD.catalog_name AND catalog_incarnation=OLD.catalog_incarnation
          AND tenant_id=OLD.tenant_id AND schema_name=OLD.schema_name AND table_name=OLD.table_name
          AND ownership=kind AND owner_id=identity;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Source namespace ownership disappeared';
    END IF;
    RETURN OLD;
END;
$$;
CREATE TRIGGER managed_source_name_claim BEFORE INSERT ON managed_source_heads
    FOR EACH ROW EXECUTE FUNCTION claim_source_table_name();
CREATE TRIGGER managed_source_name_release AFTER DELETE ON managed_source_heads
    FOR EACH ROW EXECUTE FUNCTION release_source_table_name();
CREATE TRIGGER external_source_name_claim BEFORE INSERT ON external_source_registrations
    FOR EACH ROW EXECUTE FUNCTION claim_source_table_name();
CREATE TRIGGER external_source_name_release AFTER DELETE ON external_source_registrations
    FOR EACH ROW EXECUTE FUNCTION release_source_table_name();


CREATE FUNCTION preserve_managed_source_name() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF (OLD.catalog_name,OLD.catalog_incarnation,OLD.tenant_id,OLD.schema_name,OLD.table_name,OLD.table_id)
        IS DISTINCT FROM
       (NEW.catalog_name,NEW.catalog_incarnation,NEW.tenant_id,NEW.schema_name,NEW.table_name,NEW.table_id) THEN
        RAISE EXCEPTION 'Managed source ownership cannot change in place';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_source_name_immutable BEFORE UPDATE ON managed_source_heads
    FOR EACH ROW EXECUTE FUNCTION preserve_managed_source_name();
