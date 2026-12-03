-- Persisted metadata for a SQL-to-Iceberg publication and six real PUBLIC SNAPSHOT reads, projected
-- onto the V197 columns. Opaque plan, schema, authority and manifest bytes are intentionally frozen.
-- No archived warehouse access or current lifecycle writer is needed to seed a previous schema.
INSERT INTO training_dataset_versions (
    tenant_id, catalog_name, schema_name, dataset_name,
    version, owner_principal, definition_json, definition_sha256,
    normalized_plan, normalized_plan_sha256, split_kind, split_seed,
    created_at
) VALUES (
    'tenant-a',
    'lake',
    'ml',
    'read_recovery',
    1,
    'owner',
    '{"schema":{"id":"BIGINT"},"lineage":["lake.raw.a"],"source_query":"SELECT id FROM lake.raw.a","read_strategy":"SNAPSHOT","source_snapshots":{"lake.raw.a":"7442565081531007163"},"retention_until_epoch_ms":1796157440908}',
    '24ad286bfa2093221d69453e46c4cdf953bb0c38b3a28cc012f0a82b7a7ab3df',
    '\x1a2e122c0a260a240a020a00120e0a02696412080a043a02100218023a0e0a046c616b650a037261770a016112026964321210332a0e50616e67726f76612f302e312e3052020801',
    '3673592c2667d2953705070c21d9e037f376055006dac742e13d24e8a21e3fa5',
    'ALL',
    0,
    '2026-12-02T05:35:20.908+09:00'
);

INSERT INTO training_dataset_lifecycle (
    tenant_id, catalog_name, schema_name, dataset_name,
    version, source_id, source_snapshot, source_format,
    source_uuid, source_location, source_schema_fingerprint, source_catalog_sha256,
    read_strategy, columns_json, output_schema_bytes, output_schema_sha256,
    retention_until, state, pin_owner, pin_state,
    publication_principal, authorization_scope_bytes, snapshot_manifest_sha256, snapshot_source_identity,
    snapshot_published_at, updated_at
) VALUES (
    'tenant-a',
    'lake',
    'ml',
    'read_recovery',
    1,
    'lake.raw.a',
    '7442565081531007163',
    'ICEBERG',
    '8a2026ce-5a18-47e4-bb9f-7081b9663da1',
    '/tmp/pangrova-iceberg-v197/raw/a',
    'c924f8dc47d9a92456ea30dcaf245576b9ff247ffd4527a3554d8c607d2ef220',
    'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
    'SNAPSHOT',
    '["id"]',
    '\x0a02696412080a043a0210021802',
    '7e17a2b2045a7b72f7c21de59a869493611e94ae338fe5493e0522fefb53e99a',
    '2026-12-02T05:37:20.908+09:00',
    'PUBLISHED',
    'training-dataset:30c1cbca0ef553e13e95c72d17279589910bb99f19f2d6114d1b18f1e16befe5:generation:0:attempt:dataset-v1',
    'PINNED',
    'owner',
    convert_to('{"permissions":[{"catalog":"lake","schema":"raw","table":"a","columns":["id"],"privilege":"SELECT","readMode":"SECURITY_TRANSFORMED","rowFilter":null,"columnMasks":{"id":null}},{"catalog":"lake","schema":"ml","table":"read_recovery","columns":[],"privilege":"ALTER","readMode":"NONE","rowFilter":null,"columnMasks":{}}],"definition":null}','UTF8'),
    '1999eaed4b1913033ea1621f039b5d753237f6a8c6713eab66543d914dd00726',
    '051fb158d34c4f3285c15c8a003d5f60af5d2bb6d53bf0d9a5ab09026f9c3035',
    '2026-12-02T05:35:20.908+09:00',
    '2026-12-02T05:35:20.908+09:00'
);

INSERT INTO dataset_source_retention_members (
    tenant_id, catalog_name, schema_name, dataset_name, version, ordinal, source_id, source_snapshot,
    source_format, source_uuid, source_location, source_schema_fingerprint, source_catalog_sha256,
    source_identity, pin_owner, pin_state
)
SELECT tenant_id, catalog_name, schema_name, dataset_name, version, 0, source_id, source_snapshot,
       source_format, source_uuid, source_location, source_schema_fingerprint, source_catalog_sha256,
       snapshot_source_identity, pin_owner, pin_state
FROM training_dataset_lifecycle;

WITH admitted(read_id, state, fence, created_delta_ms, lifetime_seconds) AS (VALUES
    ('6dae66d4-9d51-45cd-94b8-7ecb272e514d', 'ACTIVE', 2, 0, 30),
    ('dd38c59d-d9be-40e7-a3cc-25118338baf1', 'PREPARING', 3, 1, 30),
    ('30cc829c-ec86-42c6-9e2f-c62a28445ad2', 'CLOSING', 4, 2, 30),
    ('a4812ec2-c4ac-44ab-ab3c-4657f0929316', 'ACTIVE', 5, 3, 30),
    ('1a142dd2-87d7-47b2-adab-484ed9e88db4', 'ACTIVE', 6, 4, 1),
    ('2542dd92-665d-45ae-b1ab-9eb18d998a39', 'CLOSING', 7, 5, 30)
)
INSERT INTO training_dataset_read_leases (
    tenant_id, read_id, catalog_name, schema_name, dataset_name, version, read_strategy, manifest_sha256,
    principal, projection_json, state, owner_id, owner_incarnation, owner_fence, expires_at, created_at, updated_at
)
SELECT tenant_id, read_id, catalog_name, schema_name, dataset_name, version, 'SNAPSHOT', snapshot_manifest_sha256,
       publication_principal, columns_json, admitted.state, 'previous-coordinator', 'old-process', fence,
       published + lifetime_seconds * interval '1 second', published, published
FROM training_dataset_lifecycle d CROSS JOIN admitted
CROSS JOIN LATERAL (SELECT d.snapshot_published_at + created_delta_ms * interval '1 millisecond' AS published) clock;

-- Execution owners remain live for the test, independent of the archived read TTL. Five reads hold a
-- bound tenant slot, while the original fourth read was a legitimate standalone legacy admission.
INSERT INTO execution_anchor (execution_id, owner_id, owner_incarnation, fencing_token, acquired_at, expires_at, version)
SELECT read_id, owner_id, owner_incarnation, owner_fence, now(), now() + interval '15 minutes', 1
FROM training_dataset_read_leases;
SELECT setval('execution_anchor_token_seq', (SELECT max(owner_fence) FROM training_dataset_read_leases));
SELECT reserve_tenant_query_slot(tenant_id, read_id, 16, true)
FROM training_dataset_read_leases WHERE owner_fence <> 5;
