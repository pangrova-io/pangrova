-- Preserve every prior declaration as serving. A private retained metadata use is explicit and never inferred.
ALTER TABLE catalog_definitions ADD COLUMN deployment_use VARCHAR(32) NOT NULL DEFAULT 'SERVING';
ALTER TABLE catalog_descriptor_revisions ADD COLUMN deployment_use VARCHAR(32) NOT NULL DEFAULT 'SERVING';

ALTER TABLE catalog_definitions ADD CONSTRAINT catalog_definitions_deployment_use_check CHECK (
    deployment_use = 'SERVING' OR
    (deployment_use = 'PRIVATE_RETAINED_METADATA' AND type = 'CONNECTOR' AND provider = 'paimon'));
ALTER TABLE catalog_descriptor_revisions ADD CONSTRAINT catalog_revisions_deployment_use_check CHECK (
    deployment_use = 'SERVING' OR
    (deployment_use = 'PRIVATE_RETAINED_METADATA' AND type = 'CONNECTOR' AND provider = 'paimon'));

-- The existing immutable revision history trigger also fences this new field.
-- Lifecycle revisions retain the original deployment use; a changed use requires a distinct incarnation.
CREATE FUNCTION reject_catalog_deployment_use_change()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.deployment_use IS DISTINCT FROM NEW.deployment_use THEN
        RAISE EXCEPTION 'catalog deployment use is immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER catalog_deployment_use_immutable
BEFORE UPDATE OF deployment_use ON catalog_definitions
FOR EACH ROW EXECUTE FUNCTION reject_catalog_deployment_use_change();
