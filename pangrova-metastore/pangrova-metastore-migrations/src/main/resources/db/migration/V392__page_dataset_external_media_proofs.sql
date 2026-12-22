-- Replace the original inline proof payload with one frozen header and bounded metadata pages.
-- Preserve the definition SHA, root SHA, source object identities and Dataset lifecycle owner.
CREATE TABLE training_dataset_external_media_pages (
    tenant_id VARCHAR(255) NOT NULL,
    catalog_name VARCHAR(255) NOT NULL,
    schema_name VARCHAR(255) NOT NULL,
    dataset_name VARCHAR(255) NOT NULL,
    version BIGINT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0 AND ordinal < 16),
    members JSONB NOT NULL CHECK (jsonb_typeof(members) = 'array' AND
        jsonb_array_length(members) BETWEEN 1 AND 8 AND octet_length(members::text) <= 65536),
    page_sha256 VARCHAR(64) NOT NULL
        CHECK (page_sha256 = encode(sha256(convert_to(members::text, 'UTF8')), 'hex')),
    PRIMARY KEY (tenant_id, catalog_name, schema_name, dataset_name, version, ordinal),
    FOREIGN KEY (tenant_id, catalog_name, schema_name, dataset_name, version)
        REFERENCES training_dataset_external_media_roots (tenant_id, catalog_name, schema_name, dataset_name, version)
);

-- V391 admitted at most eight members and made its root immutable. Preserve a pre-existing exact root.
INSERT INTO training_dataset_external_media_pages
    (tenant_id, catalog_name, schema_name, dataset_name, version, ordinal, members, page_sha256)
SELECT tenant_id, catalog_name, schema_name, dataset_name, version, 0, proof_metadata->'members',
    encode(sha256(convert_to((proof_metadata->'members')::text, 'UTF8')), 'hex')
FROM training_dataset_external_media_roots;

ALTER TABLE training_dataset_external_media_roots DISABLE TRIGGER guard_dataset_external_media_root;
UPDATE training_dataset_external_media_roots
    SET proof_metadata = (proof_metadata - 'members') ||
        jsonb_build_object('memberCount', jsonb_array_length(proof_metadata->'members'));
ALTER TABLE training_dataset_external_media_roots ENABLE TRIGGER guard_dataset_external_media_root;

ALTER TABLE training_dataset_external_media_roots ADD CONSTRAINT dataset_external_media_paged_root
    CHECK (proof_metadata ? 'memberCount' AND jsonb_typeof(proof_metadata->'memberCount') = 'number'
       AND (proof_metadata->>'memberCount')::integer BETWEEN 1 AND 128
       AND NOT (proof_metadata ? 'members'));

CREATE FUNCTION guard_dataset_external_media_page() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'Dataset external media page is immutable';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM training_dataset_lifecycle l
        JOIN training_dataset_external_media_roots r USING (tenant_id,catalog_name,schema_name,dataset_name,version)
        WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
            = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
          AND l.state = 'PUBLISHING' AND l.pin_state = 'PINNED'
          AND NEW.ordinal * 8 < (r.proof_metadata->>'memberCount')::integer
          AND jsonb_array_length(NEW.members) = LEAST(8, (r.proof_metadata->>'memberCount')::integer - NEW.ordinal * 8)
        FOR SHARE OF l) THEN
        RAISE EXCEPTION 'External media page must belong to its original publishing root';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_dataset_external_media_page
    BEFORE INSERT OR UPDATE OR DELETE ON training_dataset_external_media_pages
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_external_media_page();

CREATE TRIGGER guard_dataset_external_media_page_truncate
    BEFORE TRUNCATE ON training_dataset_external_media_pages
    FOR EACH STATEMENT EXECUTE FUNCTION guard_dataset_external_media_page();

CREATE OR REPLACE FUNCTION require_published_dataset_external_media_root() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state = 'PUBLISHED' AND EXISTS (SELECT 1 FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
          AND v.definition_json ? 'external_media'
          AND NOT EXISTS (SELECT 1 FROM training_dataset_external_media_roots r
            WHERE (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
                = (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
              AND r.definition_sha256 = v.definition_sha256
              AND (r.proof_metadata->>'memberCount')::integer =
                  jsonb_array_length(v.definition_json->'external_media'->'members')
              AND (SELECT count(*) FROM training_dataset_external_media_pages p
                    WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
                      = (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version))
                  = ((r.proof_metadata->>'memberCount')::integer + 7) / 8)) THEN
        RAISE EXCEPTION 'Published Dataset lacks its exact external media proof pages';
    END IF;
    RETURN NEW;
END;
$$;
