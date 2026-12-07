-- Canonical binary SHA ordering matches the Java immutable manifest commitment.
-- Point lookup reads at most one bounded descriptor page, not preceding pages.
CREATE INDEX dataset_physical_page_member_index ON dataset_physical_split_pages
    (tenant_id,catalog_name,schema_name,dataset_name,version,plan_sha256,last_member_id COLLATE "C");
