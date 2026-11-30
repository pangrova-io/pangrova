-- Exact accepted membership roots. Released rows are tombstones: a stale retry cannot resurrect a pin.
CREATE TABLE managed_source_retained_snapshot_pins (
    catalog_name TEXT NOT NULL, catalog_incarnation TEXT NOT NULL, tenant_id TEXT NOT NULL,
    table_id TEXT NOT NULL, published_version BIGINT NOT NULL CHECK(published_version>0),
    fingerprint TEXT NOT NULL,
    owner_namespace TEXT NOT NULL, owner_generation INTEGER NOT NULL CHECK(owner_generation>=0),
    owner_attempt TEXT NOT NULL,
    pinned_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    released_at TIMESTAMPTZ,
    PRIMARY KEY(catalog_name,catalog_incarnation,tenant_id,table_id,published_version,
                owner_namespace,owner_generation,owner_attempt),
    FOREIGN KEY(catalog_name,catalog_incarnation,tenant_id,table_id,published_version,fingerprint)
        REFERENCES managed_source_publications
            (catalog_name,catalog_incarnation,tenant_id,table_id,published_version,fingerprint)
);
CREATE INDEX managed_source_retained_snapshot_active
    ON managed_source_retained_snapshot_pins(fingerprint) WHERE released_at IS NULL;
