-- Logical row IDs are positive allocated SQL identities, not Lance physical row addresses.
-- Epochs can only be activated by a qualified physical migration; ordinary CREATE does not seed them.
CREATE TABLE managed_source_logical_row_epochs (
    catalog_name TEXT NOT NULL, catalog_incarnation TEXT NOT NULL, tenant_id TEXT NOT NULL,
    table_id TEXT NOT NULL, generation BIGINT NOT NULL CHECK(generation>0),
    activation_version BIGINT NOT NULL CHECK(activation_version>0),
    activation_fingerprint TEXT NOT NULL,
    contract_version INTEGER NOT NULL CHECK(contract_version=1),
    field_name TEXT NOT NULL CHECK(field_name='_pangrova_logical_row_id'),
    field_id INTEGER NOT NULL CHECK(field_id>=0),
    physical_schema_sha256 BYTEA NOT NULL CHECK(octet_length(physical_schema_sha256)=32),
    next_row_id BIGINT NOT NULL CHECK(next_row_id>0),
    PRIMARY KEY(catalog_name,catalog_incarnation,tenant_id,table_id,generation),
    FOREIGN KEY(catalog_name,catalog_incarnation,tenant_id,table_id,activation_version,activation_fingerprint)
        REFERENCES managed_source_publications
            (catalog_name,catalog_incarnation,tenant_id,table_id,published_version,fingerprint)
);

-- Ranges are permanent; deletion, abort and execution-anchor expiry never recycle an ID.
CREATE TABLE managed_source_logical_row_ranges (
    catalog_name TEXT NOT NULL, catalog_incarnation TEXT NOT NULL, tenant_id TEXT NOT NULL,
    table_id TEXT NOT NULL, generation BIGINT NOT NULL,
    execution_id TEXT NOT NULL, logical_writer_id TEXT NOT NULL,
    range_sequence INTEGER NOT NULL CHECK(range_sequence>=0),
    operation TEXT NOT NULL CHECK(operation IN ('APPEND','OVERWRITE','MERGE_INSERT')),
    base_version BIGINT NOT NULL CHECK(base_version>0), base_fingerprint TEXT NOT NULL,
    first_id BIGINT NOT NULL CHECK(first_id>0), end_exclusive BIGINT NOT NULL CHECK(end_exclusive>first_id),
    owner_id TEXT NOT NULL, owner_incarnation TEXT NOT NULL, owner_token BIGINT NOT NULL CHECK(owner_token>0),
    PRIMARY KEY(catalog_name,catalog_incarnation,tenant_id,table_id,generation,
                execution_id,logical_writer_id,range_sequence),
    UNIQUE(catalog_name,catalog_incarnation,tenant_id,table_id,generation,first_id),
    FOREIGN KEY(catalog_name,catalog_incarnation,tenant_id,table_id,generation)
        REFERENCES managed_source_logical_row_epochs
            (catalog_name,catalog_incarnation,tenant_id,table_id,generation),
    FOREIGN KEY(catalog_name,catalog_incarnation,tenant_id,table_id,base_version,base_fingerprint)
        REFERENCES managed_source_publications
            (catalog_name,catalog_incarnation,tenant_id,table_id,published_version,fingerprint)
);
