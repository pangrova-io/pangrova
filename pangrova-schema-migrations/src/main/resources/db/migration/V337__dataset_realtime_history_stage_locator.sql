-- Keep the original object and partition identity contract. A committed realtime stage
-- has a fixed immutable revision of its own; V312 occurrence uniqueness is unchanged.
ALTER TABLE dataset_physical_manifest_intake_members
    DROP CONSTRAINT dataset_physical_manifest_intake_members_locator_domain_check,
    ADD CONSTRAINT dataset_physical_manifest_intake_members_locator_domain_check
    CHECK (locator_domain IN ('OBJECT_REVISION','MANIFEST_PARTITION','REALTIME_HISTORY_STAGE'));
