-- A new immutable catalog revision may seal the exact installed connector storage contract.
-- Existing rows and v1 references are not rewritten or retroactively qualified.
ALTER TABLE catalog_definitions ADD COLUMN storage_contract JSONB;
ALTER TABLE catalog_descriptor_revisions ADD COLUMN storage_contract JSONB;

-- This is structural identity, not provider qualification or a user catalog property.
CREATE FUNCTION valid_catalog_storage_contract(contract JSONB, catalog_provider VARCHAR, catalog_type VARCHAR)
RETURNS BOOLEAN LANGUAGE SQL IMMUTABLE AS $$
    SELECT contract IS NULL OR (
        catalog_type = 'CONNECTOR'
        AND jsonb_typeof(contract) = 'object'
        AND contract ?& ARRAY['provider','revision','routes']
        AND contract - ARRAY['provider','revision','routes'] = '{}'::jsonb
        AND jsonb_typeof(contract->'provider') = 'string'
        AND contract->>'provider' = catalog_provider
        AND jsonb_typeof(contract->'revision') = 'number'
        AND contract->>'revision' ~ '^[1-9][0-9]*$'
        AND jsonb_typeof(contract->'routes') = 'object'
        AND (contract->'routes') ?& ARRAY['S3','OSS','OTHER']
        AND (contract->'routes') - ARRAY['S3','OSS','OTHER'] = '{}'::jsonb
        AND contract->'routes'->>'S3' IN ('OUTSIDE_STANDARD_ROUTING','VALIDATE_ONLY','REQUIRE_STANDARD_BINDING')
        AND contract->'routes'->>'OSS' IN ('OUTSIDE_STANDARD_ROUTING','VALIDATE_ONLY','REQUIRE_STANDARD_BINDING')
        AND contract->'routes'->>'OTHER' IN ('OUTSIDE_STANDARD_ROUTING','VALIDATE_ONLY','REQUIRE_STANDARD_BINDING')
    ) IS TRUE
$$;

ALTER TABLE catalog_definitions ADD CONSTRAINT catalog_definition_storage_contract_seal_check
    CHECK (valid_catalog_storage_contract(storage_contract, provider, type));
ALTER TABLE catalog_descriptor_revisions ADD CONSTRAINT catalog_revision_storage_contract_seal_check
    CHECK (valid_catalog_storage_contract(storage_contract, provider, type));

-- A sealed incarnation cannot lose its seal, and changes are new revisions only.
CREATE FUNCTION preserve_catalog_storage_contract_seal()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.storage_contract IS DISTINCT FROM NEW.storage_contract AND
        (NEW.revision <= OLD.revision OR (OLD.storage_contract IS NOT NULL AND NEW.storage_contract IS NULL)) THEN
        RAISE EXCEPTION 'catalog storage contract seal must advance with a new revision and cannot be removed';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER catalog_definition_storage_seal_revision
    BEFORE UPDATE OF storage_contract ON catalog_definitions
    FOR EACH ROW EXECUTE FUNCTION preserve_catalog_storage_contract_seal();
