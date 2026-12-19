-- Extend only the original read-only Stage owner projection; no new inventory, grant or rollback state.
CREATE OR REPLACE VIEW stage_frozen_native_preparation_v AS
SELECT b.child_execution_id, m.tenant_id, j.principal,
       b.binding_json->>'physicalTableId' AS table_id,
       b.binding_json->>'catalogName' AS catalog_name,
       b.binding_json->>'schemaName' AS schema_name,
       b.binding_json->>'tableName' AS table_name,
       b.binding_json->>'catalogIncarnation' AS catalog_incarnation,
       (b.binding_json->>'catalogRevision')::bigint AS catalog_revision,
       (b.binding_json->>'baseVersion')::bigint AS base_version,
       b.binding_json->>'fileColumn' AS file_column,
       (b.binding_json->>'expectedRows')::int AS expected_rows,
       j.frozen_native_write_claim->>'physicalProjectionSha256' AS projection_sha256,
       j.frozen_native_write_claim->>'workerId' AS worker_id,
       j.frozen_native_write_claim->>'workerAdmissionDomainId' AS worker_domain,
       j.frozen_native_write_claim->>'workerIncarnationId' AS worker_incarnation,
       (j.frozen_native_write_claim->>'childExecutionId'=b.child_execution_id
          AND j.frozen_native_write_claim->>'rowManifestSha256'=b.binding_json->>'rowManifestSha256'
          AND j.manifest_sha256=m.manifest_sha256 AND j.tenant_id=m.tenant_id AND j.execution_id=m.execution_id
          AND j.child_submission_started AND NOT j.cancel_requested AND j.terminal IS NULL
          AND NOT m.aborted AND m.snapshot_version IS NULL) IS TRUE AS eligible,
       j.frozen_native_write_claim->>'workerInventorySha256' AS worker_inventory_sha256
FROM stage_import_write_bindings b
JOIN stage_import_manifests m USING(import_id)
LEFT JOIN stage_import_jobs j USING(import_id)
WHERE b.publication_mode='EXACT_VERSIONED';
