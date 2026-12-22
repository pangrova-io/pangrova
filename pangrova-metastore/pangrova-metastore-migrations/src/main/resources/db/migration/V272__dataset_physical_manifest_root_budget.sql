-- Only the independently staged durable root receives the larger aggregate capacity.
-- V270 intake segments and V271 prepared pages retain their separate 256-member / byte budgets.
-- Existing root commitment, locator ordering, visibility and source ownership do not change.
ALTER TABLE dataset_physical_split_manifests
    DROP CONSTRAINT dataset_physical_split_manifests_member_count_check,
    ADD CONSTRAINT dataset_physical_manifest_root_member_budget CHECK (member_count BETWEEN 0 AND 500000);

ALTER TABLE dataset_physical_manifest_intakes
    DROP CONSTRAINT dataset_physical_manifest_intakes_member_count_check,
    DROP CONSTRAINT dataset_physical_manifest_intakes_retained_bytes_check,
    ADD CONSTRAINT dataset_physical_intake_root_member_budget CHECK (member_count BETWEEN 0 AND 500000),
    ADD CONSTRAINT dataset_physical_intake_root_byte_budget CHECK (retained_bytes BETWEEN 0 AND 1073741824);
