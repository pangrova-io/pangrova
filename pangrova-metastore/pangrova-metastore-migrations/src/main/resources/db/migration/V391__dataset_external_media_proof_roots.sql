-- One immutable, metadata-only provider proof root for the original Dataset version.
-- External custody is never accepted by an engine physical retirement operation.
CREATE TABLE training_dataset_external_media_roots (
    tenant_id VARCHAR(255) NOT NULL,
    catalog_name VARCHAR(255) NOT NULL,
    schema_name VARCHAR(255) NOT NULL,
    dataset_name VARCHAR(255) NOT NULL,
    version BIGINT NOT NULL,
    definition_sha256 VARCHAR(64) NOT NULL CHECK (definition_sha256 ~ '^[a-f0-9]{64}$'),
    root_sha256 VARCHAR(64) NOT NULL CHECK (root_sha256 ~ '^[a-f0-9]{64}$'),
    proof_metadata JSONB NOT NULL CHECK (jsonb_typeof(proof_metadata) = 'object'),
    recorded_at TIMESTAMPTZ(6) NOT NULL,
    PRIMARY KEY (tenant_id, catalog_name, schema_name, dataset_name, version),
    FOREIGN KEY (tenant_id, catalog_name, schema_name, dataset_name, version)
        REFERENCES training_dataset_lifecycle (tenant_id, catalog_name, schema_name, dataset_name, version),
    CHECK (octet_length(proof_metadata::text) <= 65536)
);

CREATE FUNCTION guard_dataset_external_media_root() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'Dataset external media root is immutable';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM training_dataset_lifecycle l
        JOIN training_dataset_versions v USING (tenant_id, catalog_name, schema_name, dataset_name, version)
        WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
            = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
          AND l.state = 'PUBLISHING' AND l.pin_state = 'PINNED' AND l.read_strategy = 'SNAPSHOT'
          AND v.definition_sha256 = NEW.definition_sha256 AND v.definition_json ? 'external_media') THEN
        RAISE EXCEPTION 'External media root must belong to its original retained Dataset publication';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_dataset_external_media_root
    BEFORE INSERT OR UPDATE OR DELETE ON training_dataset_external_media_roots
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_external_media_root();

CREATE TRIGGER guard_dataset_external_media_root_truncate
    BEFORE TRUNCATE ON training_dataset_external_media_roots
    FOR EACH STATEMENT EXECUTE FUNCTION guard_dataset_external_media_root();

-- Protect the state boundary independently of a particular Java publication caller.
CREATE FUNCTION require_published_dataset_external_media_root() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state = 'PUBLISHED' AND EXISTS (SELECT 1 FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
          AND v.definition_json ? 'external_media'
          AND NOT EXISTS (SELECT 1 FROM training_dataset_external_media_roots media
            WHERE (media.tenant_id,media.catalog_name,media.schema_name,media.dataset_name,media.version)
                = (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
              AND media.definition_sha256 = v.definition_sha256)) THEN
        RAISE EXCEPTION 'Published Dataset lacks its original external media proof root';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER require_published_dataset_external_media_root
    BEFORE INSERT OR UPDATE OF state ON training_dataset_lifecycle
    FOR EACH ROW EXECUTE FUNCTION require_published_dataset_external_media_root();
