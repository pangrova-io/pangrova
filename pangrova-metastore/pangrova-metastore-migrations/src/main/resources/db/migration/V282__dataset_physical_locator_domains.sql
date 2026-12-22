-- No physical carrier is invented for a manifest partition. The existing exact object
-- identity remains unchanged; intake uniqueness is typed by its physical locator domain.
ALTER TABLE dataset_physical_manifest_intake_members
    ADD COLUMN locator_domain VARCHAR(32) NOT NULL DEFAULT 'OBJECT_REVISION'
    CHECK (locator_domain IN ('OBJECT_REVISION','MANIFEST_PARTITION'));
ALTER TABLE dataset_physical_manifest_intake_members
    RENAME COLUMN object_key TO locator_key;
ALTER TABLE dataset_physical_manifest_intake_members
    RENAME COLUMN object_version TO locator_revision;
-- Rebuild only the old object-only uniqueness constraint; preserve its exact semantics for object rows.
DO $$
DECLARE old_constraint TEXT;
BEGIN
    SELECT conname INTO STRICT old_constraint
      FROM pg_constraint
     WHERE conrelid='dataset_physical_manifest_intake_members'::regclass AND contype='u';
    EXECUTE format('ALTER TABLE dataset_physical_manifest_intake_members DROP CONSTRAINT %I', old_constraint);
END $$;
ALTER TABLE dataset_physical_manifest_intake_members
    ADD CONSTRAINT dataset_physical_intake_locator_unique
    UNIQUE (build_id,locator_domain,locator_key,locator_revision);
ALTER TABLE dataset_physical_manifest_intake_members ALTER COLUMN locator_domain DROP DEFAULT;
