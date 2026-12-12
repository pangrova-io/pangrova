-- Original SDK publication and compaction admission captured on PostgreSQL at V244
-- by IcebergJdbcPublicationIntegrationTest in revision 4dcee9e1b.
-- Replay the original write transitions with all V244 checks and triggers active.

CREATE TABLE iceberg_tables (
    catalog_name character varying(255) NOT NULL,
    table_namespace character varying(255) NOT NULL,
    table_name character varying(255) NOT NULL,
    metadata_location character varying(1000),
    previous_metadata_location character varying(1000),
    iceberg_type character varying(5)
);

ALTER TABLE ONLY iceberg_tables
    ADD CONSTRAINT iceberg_tables_pkey PRIMARY KEY (catalog_name, table_namespace, table_name);

INSERT INTO tenants(tenant_id,name,status,created_at,updated_at) VALUES('tenant','tenant','ACTIVE',now(),now());

INSERT INTO tenant_user_memberships(user_principal,tenant_id) VALUES('alice','tenant');

INSERT INTO pangrova_roles(role_name) VALUES('writer');

INSERT INTO pangrova_user_roles(user_id,role_name) VALUES('alice','writer');

INSERT INTO security_grants(role_name,privilege,object_type,catalog_name,schema_name,table_name) VALUES('writer','INSERT','TABLE','lake','db','docs');

INSERT INTO table_control_registry
(table_id,catalog_name,schema_name,table_name,format,format_table_uuid,format_location,
 ownership_mode,state,provenance,catalog_incarnation_id,catalog_revision)
VALUES('405c0210-7b6d-44e6-930d-ce8228491ca8','lake','db','docs','ICEBERG','4465700d-20f4-439b-b177-cff6eda6c99a','s3://fixture-bucket/warehouse/db/docs','MANAGED','ACTIVE','CREATED','11cb57e4-4fe2-474c-a452-8013cf1a946e',1);

INSERT INTO table_control_name_reservation(catalog_name,schema_name,table_name,table_id)
VALUES('lake','db','docs','405c0210-7b6d-44e6-930d-ce8228491ca8');

WITH lease_clock AS MATERIALIZED (SELECT clock_timestamp() AS sampled_at)
INSERT INTO execution_anchor
    (execution_id, owner_id, owner_incarnation, fencing_token, acquired_at, expires_at, version)
SELECT 'd01dbbf1-16e8-44d0-b07a-0e29afd4a302', 'node', 'process', nextval('execution_anchor_token_seq'), sampled_at, sampled_at + CAST('600000 milliseconds' AS interval), 1
FROM lease_clock
ON CONFLICT DO NOTHING
RETURNING fencing_token;

WITH lease_clock AS MATERIALIZED (SELECT clock_timestamp() AS sampled_at)
UPDATE execution_anchor
SET acquired_at=sampled_at, expires_at=sampled_at + CAST('600000 milliseconds' AS interval)
FROM lease_clock
WHERE execution_id='d01dbbf1-16e8-44d0-b07a-0e29afd4a302' AND fencing_token='2' AND version=1
    AND NOT EXISTS (SELECT 1 FROM execution_read_window w
        WHERE w.execution_id=execution_anchor.execution_id AND w.protected_until>sampled_at)
RETURNING owner_id, owner_incarnation, fencing_token, acquired_at, expires_at, version;

WITH existing AS MATERIALIZED (SELECT state, commit_fingerprint FROM write_commit_receipts WHERE query_id = 'd01dbbf1-16e8-44d0-b07a-0e29afd4a302'), inserted AS (INSERT INTO write_commit_journal (query_id, catalog_name, table_name, state, timestamp_ms, fragments, write_mode, idempotency_key, owner_id, tenant_id, base_snapshot_id, commit_fingerprint, owner_incarnation, execution_fencing_token, write_output_binding, principal, deferred_authorization_scope, published_version, manifest_sha256, copy_claim_key, copy_load_generation, copy_claim_digest, copy_table_uuid, cdc_stream_id, cdc_source_epoch, cdc_offset_ranges, cdc_event_time_evidence, cdc_watermark_policy_evidence, cdc_source_provider, cdc_source_incarnation) SELECT 'd01dbbf1-16e8-44d0-b07a-0e29afd4a302', 'lake', 'db.docs', 'PENDING', '1797047110485', '{"\\x5b7b22737065632d6964223a302c22636f6e74656e74223a2264617461222c2266696c652d70617468223a2273333a2f2f666978747572652d6275636b65742f77617265686f7573652f64622f646f63732f646174612f35646637656164322d316334392d343032352d616635632d6666366333653135303161322e70617271756574222c2266696c652d666f726d6174223a2270617271756574222c22706172746974696f6e223a5b5d2c2266696c652d73697a652d696e2d6279746573223a3432372c227265636f72642d636f756e74223a312c22636f6c756d6e2d73697a6573223a7b226b657973223a5b315d2c2276616c756573223a5b34365d7d2c2276616c75652d636f756e7473223a7b226b657973223a5b315d2c2276616c756573223a5b315d7d2c226e756c6c2d76616c75652d636f756e7473223a7b226b657973223a5b315d2c2276616c756573223a5b305d7d2c226e616e2d76616c75652d636f756e7473223a7b226b657973223a5b5d2c2276616c756573223a5b5d7d2c226c6f7765722d626f756e6473223a7b226b657973223a5b315d2c2276616c756573223a5b2230373030303030303030303030303030225d7d2c2275707065722d626f756e6473223a7b226b657973223a5b315d2c2276616c756573223a5b2230373030303030303030303030303030225d7d2c2273706c69742d6f666673657473223a5b345d2c22736f72742d6f726465722d6964223a307d5d"}', 'INSERT', '5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a', 'node', 'tenant', '-1', '5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a', 'process', '2', '\x12ca040a5d0a046c616b651207696365626572671a2431316362353765342d346665322d343734632d613435322d38303133636631613934366520012a2408011220d61b9184bfbfbc7accd694c0fbefb8cb6ee25076d9ebe116e3473f92ef39630c12e8030a2b70616e67726f76612e696f2f636f6e6e6563746f722f696365626572672f6f75747075742d68616e646c6510051a8c0300000002646200000004646f63730000002434343635373030642d323066342d343339622d623137372d6366663665646136633939610000002573333a2f2f666978747572652d6275636b65742f77617265686f7573652f64622f646f63730000005d7b2274797065223a22737472756374222c22736368656d612d6964223a302c226669656c6473223a5b7b226964223a312c226e616d65223a226964222c227265717569726564223a747275652c2274797065223a226c6f6e67227d5d7d000000197b22737065632d6964223a302c226669656c6473223a5b5d7d00000002ffffffffffffffff00000006494e53455254000000044e4f4e4500000000000000020000002570616e67726f76612e67656e6572617465642d636f6c756d6e732e76312e7061796c6f6164000000044341453d0000002470616e67726f76612e67656e6572617465642d636f6c756d6e732e76312e7368613235360000002c2b34326e363173624f5a357a49526564724a36665a586339637a486834775655343545655179586837786b3d22240801122071be35328b1a6069b8055eeab7805aa7c195470dfa6ff0e05e7e3349cf88804e2a026964', 'alice', '\x7b227065726d697373696f6e73223a5b7b22636174616c6f67223a226c616b65222c22736368656d61223a226462222c227461626c65223a22646f6373222c22636f6c756d6e73223a5b5d2c2270726976696c656765223a22494e53455254222c22726561644d6f6465223a224e4f4e45222c22726f7746696c746572223a6e756c6c2c22636f6c756d6e4d61736b73223a7b7d7d5d2c22646566696e6974696f6e223a7b22636174616c6f67223a226c616b65222c22736368656d61223a226462222c227461626c65223a22646f6373222c22736368656d61536861323536223a2266666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666222c2267656e657261746564436f6c756d6e73536861323536223a2266666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666222c2268617347656e657261746564436f6c756d6e73223a66616c73652c226d6f64656c73223a5b5d7d7d', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL::jsonb, NULL::jsonb, NULL::jsonb, NULL, NULL WHERE NOT EXISTS (SELECT 1 FROM existing) ON CONFLICT (query_id) DO NOTHING RETURNING state, commit_fingerprint) SELECT state, commit_fingerprint FROM inserted UNION ALL SELECT state, commit_fingerprint FROM existing;

INSERT INTO write_commit_reserved_objects
(reservation,fingerprint,execution_id,tenant_id,catalog_name,catalog_incarnation,catalog_revision,
 schema_name,table_name,control_table_id,format_table_uuid,base_snapshot,provider,storage_scope,
 table_root,uri,object_key,bytes,sha256)
VALUES('25adb71d-560e-4572-99a8-95437f753551','5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a','d01dbbf1-16e8-44d0-b07a-0e29afd4a302','tenant','lake','11cb57e4-4fe2-474c-a452-8013cf1a946e','1','db','docs','405c0210-7b6d-44e6-930d-ce8228491ca8','4465700d-20f4-439b-b177-cff6eda6c99a','-1','S3','ab75a071633ec9c2f50b9a1892241113f0604c9e287a928f833a1d4b99ccc65c','s3://fixture-bucket/warehouse/db/docs','s3://fixture-bucket/warehouse/db/docs/metadata/00000-4caa5fa8-e605-4fa1-b914-66c4b0ac4778.metadata.json','warehouse/db/docs/metadata/00000-4caa5fa8-e605-4fa1-b914-66c4b0ac4778.metadata.json','710','\xbbdf04a723d81b46e08a8f005ee02cc9698f0c68d407cfa749e6bf6eace768c2');

UPDATE write_commit_reserved_objects SET state='STARTED',object_version=NULL WHERE reservation='25adb71d-560e-4572-99a8-95437f753551';

UPDATE write_commit_reserved_objects SET state='ACKNOWLEDGED',object_version='original-version' WHERE reservation='25adb71d-560e-4572-99a8-95437f753551';

UPDATE write_commit_reserved_objects SET state='VERIFIED',object_version='original-version' WHERE reservation='25adb71d-560e-4572-99a8-95437f753551';

INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name, metadata_location, previous_metadata_location, iceberg_type)  VALUES ('lake','db','docs','s3://fixture-bucket/warehouse/db/docs/metadata/00000-4caa5fa8-e605-4fa1-b914-66c4b0ac4778.metadata.json',null,'TABLE');

INSERT INTO write_commit_reserved_objects
(reservation,fingerprint,execution_id,tenant_id,catalog_name,catalog_incarnation,catalog_revision,
 schema_name,table_name,control_table_id,format_table_uuid,base_snapshot,provider,storage_scope,
 table_root,uri,object_key,bytes,sha256)
VALUES('cea31793-27dd-4235-a5a3-a5b0e1d2437c','5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a','d01dbbf1-16e8-44d0-b07a-0e29afd4a302','tenant','lake','11cb57e4-4fe2-474c-a452-8013cf1a946e','1','db','docs','405c0210-7b6d-44e6-930d-ce8228491ca8','4465700d-20f4-439b-b177-cff6eda6c99a','-1','S3','ab75a071633ec9c2f50b9a1892241113f0604c9e287a928f833a1d4b99ccc65c','s3://fixture-bucket/warehouse/db/docs','s3://fixture-bucket/warehouse/db/docs/data/5df7ead2-1c49-4025-af5c-ff6c3e1501a2.parquet','warehouse/db/docs/data/5df7ead2-1c49-4025-af5c-ff6c3e1501a2.parquet','427','\x246154062c613bec75560ee0664f310d7018ef5881fc35c95a174eb4662b9f5d');

UPDATE write_commit_reserved_objects SET state='STARTED',object_version=NULL WHERE reservation='cea31793-27dd-4235-a5a3-a5b0e1d2437c';

UPDATE write_commit_reserved_objects SET state='ACKNOWLEDGED',object_version='original-version-2' WHERE reservation='cea31793-27dd-4235-a5a3-a5b0e1d2437c';

UPDATE write_commit_reserved_objects SET state='VERIFIED',object_version='original-version-2' WHERE reservation='cea31793-27dd-4235-a5a3-a5b0e1d2437c';

INSERT INTO write_commit_reserved_objects
(reservation,fingerprint,execution_id,tenant_id,catalog_name,catalog_incarnation,catalog_revision,
 schema_name,table_name,control_table_id,format_table_uuid,base_snapshot,provider,storage_scope,
 table_root,uri,object_key,bytes,sha256)
VALUES('48bc3465-3818-442f-b559-0867bfbd07de','5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a','d01dbbf1-16e8-44d0-b07a-0e29afd4a302','tenant','lake','11cb57e4-4fe2-474c-a452-8013cf1a946e','1','db','docs','405c0210-7b6d-44e6-930d-ce8228491ca8','4465700d-20f4-439b-b177-cff6eda6c99a','-1','S3','ab75a071633ec9c2f50b9a1892241113f0604c9e287a928f833a1d4b99ccc65c','s3://fixture-bucket/warehouse/db/docs','s3://fixture-bucket/warehouse/db/docs/metadata/28c58d3a-3bed-4097-abe0-66d7db2555d6-m0.avro','warehouse/db/docs/metadata/28c58d3a-3bed-4097-abe0-66d7db2555d6-m0.avro','6947','\x5bdeadef9ac263b80567db63a6f47a4283c111fbd5d129f88960b5fc88006ebb');

UPDATE write_commit_reserved_objects SET state='STARTED',object_version=NULL WHERE reservation='48bc3465-3818-442f-b559-0867bfbd07de';

UPDATE write_commit_reserved_objects SET state='ACKNOWLEDGED',object_version='original-version-3' WHERE reservation='48bc3465-3818-442f-b559-0867bfbd07de';

UPDATE write_commit_reserved_objects SET state='VERIFIED',object_version='original-version-3' WHERE reservation='48bc3465-3818-442f-b559-0867bfbd07de';

INSERT INTO write_commit_reserved_objects
(reservation,fingerprint,execution_id,tenant_id,catalog_name,catalog_incarnation,catalog_revision,
 schema_name,table_name,control_table_id,format_table_uuid,base_snapshot,provider,storage_scope,
 table_root,uri,object_key,bytes,sha256)
VALUES('5e91a2d3-b16d-4030-bc76-05ffa7c461bc','5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a','d01dbbf1-16e8-44d0-b07a-0e29afd4a302','tenant','lake','11cb57e4-4fe2-474c-a452-8013cf1a946e','1','db','docs','405c0210-7b6d-44e6-930d-ce8228491ca8','4465700d-20f4-439b-b177-cff6eda6c99a','-1','S3','ab75a071633ec9c2f50b9a1892241113f0604c9e287a928f833a1d4b99ccc65c','s3://fixture-bucket/warehouse/db/docs','s3://fixture-bucket/warehouse/db/docs/metadata/snap-8447695621244510292-1-28c58d3a-3bed-4097-abe0-66d7db2555d6.avro','warehouse/db/docs/metadata/snap-8447695621244510292-1-28c58d3a-3bed-4097-abe0-66d7db2555d6.avro','4448','\x2f6f725c2805b43ede095372b55fafa9224c6b5d00e0623e4567fa60b785bc98');

UPDATE write_commit_reserved_objects SET state='STARTED',object_version=NULL WHERE reservation='5e91a2d3-b16d-4030-bc76-05ffa7c461bc';

UPDATE write_commit_reserved_objects SET state='ACKNOWLEDGED',object_version='original-version-4' WHERE reservation='5e91a2d3-b16d-4030-bc76-05ffa7c461bc';

UPDATE write_commit_reserved_objects SET state='VERIFIED',object_version='original-version-4' WHERE reservation='5e91a2d3-b16d-4030-bc76-05ffa7c461bc';

INSERT INTO write_commit_reserved_objects
(reservation,fingerprint,execution_id,tenant_id,catalog_name,catalog_incarnation,catalog_revision,
 schema_name,table_name,control_table_id,format_table_uuid,base_snapshot,provider,storage_scope,
 table_root,uri,object_key,bytes,sha256)
VALUES('da3207ae-809d-4946-ba67-c15dfd4d423c','5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a','d01dbbf1-16e8-44d0-b07a-0e29afd4a302','tenant','lake','11cb57e4-4fe2-474c-a452-8013cf1a946e','1','db','docs','405c0210-7b6d-44e6-930d-ce8228491ca8','4465700d-20f4-439b-b177-cff6eda6c99a','-1','S3','ab75a071633ec9c2f50b9a1892241113f0604c9e287a928f833a1d4b99ccc65c','s3://fixture-bucket/warehouse/db/docs','s3://fixture-bucket/warehouse/db/docs/metadata/00001-5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a.metadata.json','warehouse/db/docs/metadata/00001-5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a.metadata.json','2054','\xc9480074dafc49e8457105ac41f29aea5a8dde28d25e829bed4ba015f94daaf9');

UPDATE write_commit_reserved_objects SET state='STARTED',object_version=NULL WHERE reservation='da3207ae-809d-4946-ba67-c15dfd4d423c';

UPDATE write_commit_reserved_objects SET state='ACKNOWLEDGED',object_version='original-version-5' WHERE reservation='da3207ae-809d-4946-ba67-c15dfd4d423c';

UPDATE write_commit_reserved_objects SET state='VERIFIED',object_version='original-version-5' WHERE reservation='da3207ae-809d-4946-ba67-c15dfd4d423c';

UPDATE write_commit_journal SET publication_started=true WHERE query_id='d01dbbf1-16e8-44d0-b07a-0e29afd4a302' AND commit_fingerprint='5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a'
AND state='PENDING' AND published_version IS NULL AND manifest_sha256 IS NULL;

UPDATE write_commit_journal SET publication_started=true WHERE query_id='d01dbbf1-16e8-44d0-b07a-0e29afd4a302' AND commit_fingerprint='5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a'
AND state='PENDING' AND published_version IS NULL AND manifest_sha256 IS NULL;

INSERT INTO iceberg_catalog_publications
(fingerprint,catalog_schema,parent_fingerprint,base_slot,metadata_slot,snapshot_id,sequence_number,
 membership_sha256,member_count) VALUES('5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a',current_schema(),NULL,'25adb71d-560e-4572-99a8-95437f753551','da3207ae-809d-4946-ba67-c15dfd4d423c','8447695621244510292','1','\xf4c8c83dd7c3aac27b2673adf20339cc95aacfc57e1a71bbfd6c2deb02e0487b','4');

INSERT INTO iceberg_catalog_publication_members(fingerprint,reservation) VALUES('5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a','cea31793-27dd-4235-a5a3-a5b0e1d2437c');

INSERT INTO iceberg_catalog_publication_members(fingerprint,reservation) VALUES('5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a','da3207ae-809d-4946-ba67-c15dfd4d423c');

INSERT INTO iceberg_catalog_publication_members(fingerprint,reservation) VALUES('5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a','48bc3465-3818-442f-b559-0867bfbd07de');

INSERT INTO iceberg_catalog_publication_members(fingerprint,reservation) VALUES('5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a','5e91a2d3-b16d-4030-bc76-05ffa7c461bc');

UPDATE iceberg_tables SET metadata_location='s3://fixture-bucket/warehouse/db/docs/metadata/00001-5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a.metadata.json',previous_metadata_location='s3://fixture-bucket/warehouse/db/docs/metadata/00000-4caa5fa8-e605-4fa1-b914-66c4b0ac4778.metadata.json'
WHERE catalog_name='lake' AND table_namespace='db' AND table_name='docs' AND metadata_location='s3://fixture-bucket/warehouse/db/docs/metadata/00000-4caa5fa8-e605-4fa1-b914-66c4b0ac4778.metadata.json'
AND (iceberg_type='TABLE' OR iceberg_type IS NULL);

UPDATE write_commit_journal SET state='COMMITTED',published_version='8447695621244510292',manifest_sha256='\xf4c8c83dd7c3aac27b2673adf20339cc95aacfc57e1a71bbfd6c2deb02e0487b' WHERE query_id='d01dbbf1-16e8-44d0-b07a-0e29afd4a302' AND commit_fingerprint='5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a' AND state IN ('PENDING','COMMITTED') AND ((state = 'PENDING' AND published_version IS NULL AND manifest_sha256 IS NULL) OR (published_version='8447695621244510292' AND manifest_sha256='\xf4c8c83dd7c3aac27b2673adf20339cc95aacfc57e1a71bbfd6c2deb02e0487b'));

INSERT INTO table_control_maintenance_run
(run_id,table_id,operation,mode,state,version_before,actor,started_at,details)
VALUES('de839986-7723-4441-98b7-88f6a7bfc7c8','405c0210-7b6d-44e6-930d-ce8228491ca8','COMPACT','MANUAL','RUNNING','4465700d-20f4-439b-b177-cff6eda6c99a:8447695621244510292:1:0:0','owner',clock_timestamp(),
    jsonb_build_object('lease_holder','coordinator-maintenance'::text,'lease_epoch','2'::text,'maintenance_tenant','tenant'::text));

INSERT INTO distributed_lease(lease_key,holder_id,epoch,acquired_at,expires_at)
VALUES('table-maintenance:405c0210-7b6d-44e6-930d-ce8228491ca8','coordinator-maintenance','2',clock_timestamp(),clock_timestamp()+INTERVAL '10 minutes');

INSERT INTO iceberg_compaction_admissions
(fingerprint,run_id,parent_fingerprint,actor,lease_holder,lease_epoch,version_before)
VALUES('49af7f45f01a9906d876349531c33f1f83e0f5d1978db0295e0d5e1f3eef8dc4','de839986-7723-4441-98b7-88f6a7bfc7c8','5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a','owner','coordinator-maintenance','2','4465700d-20f4-439b-b177-cff6eda6c99a:8447695621244510292:1:0:0') ON CONFLICT(run_id) DO NOTHING;

INSERT INTO iceberg_compaction_admissions
(fingerprint,run_id,parent_fingerprint,actor,lease_holder,lease_epoch,version_before)
VALUES('49af7f45f01a9906d876349531c33f1f83e0f5d1978db0295e0d5e1f3eef8dc4','de839986-7723-4441-98b7-88f6a7bfc7c8','5c5cabf029557e64dc30b8b7ff40e7c1a4130c45c952ce61ff151af7389eb30a','owner','coordinator-maintenance','2','4465700d-20f4-439b-b177-cff6eda6c99a:8447695621244510292:1:0:0') ON CONFLICT(run_id) DO NOTHING;
