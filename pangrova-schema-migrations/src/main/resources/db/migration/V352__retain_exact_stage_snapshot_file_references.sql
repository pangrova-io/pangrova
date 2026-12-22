-- Project the exact published FILE roots from original Stage evidence; no additional source of truth.
-- This is retention evidence, not a read grant, object-retirement decision or historical backfill.
CREATE VIEW stage_published_exact_file_references AS
SELECT membership.import_id, membership.tenant_id, membership.destination_id AS table_id,
       membership.published_version AS snapshot_version, membership.fingerprint,
       membership.snapshot_manifest_sha256, admitted.source_sha256, selected.publication_id,
       reserved.provider, reserved.scope_sha256, reserved.object_key, acknowledged.version_id,
       selected.content_sha256, selected.content_bytes
FROM managed_file_stage_memberships membership
JOIN stage_import_jobs job USING(import_id)
JOIN stage_import_copy_admissions admitted USING(import_id)
JOIN stage_import_exact_joined_selections joined_selection ON joined_selection.nonce_sha256=admitted.nonce_sha256
JOIN managed_file_exact_publication_selection selected
    ON selected.publication_id=joined_selection.selected_publication_id AND selected.tenant_id=membership.tenant_id
JOIN stage_import_exact_publication_reservations reserved ON reserved.publication_id=selected.publication_id
JOIN stage_import_exact_publication_acks acknowledged ON acknowledged.publication_id=selected.publication_id
WHERE job.frozen_native_write_claim->>'childExecutionId'=membership.execution_id
  AND admitted.manifest_sha256=membership.import_manifest
  AND admitted.closed_kind='RESULT' AND admitted.closed_succeeded AND admitted.redeemed
  AND admitted.closed_result_sha256=joined_selection.closed_result_sha256
  AND admitted.closed_result_sha256=encode(sha256(admitted.closed_result_bytes),'hex')
  AND stage_exact_joined_selection_matches(joined_selection.nonce_sha256,joined_selection.candidate_publication_id,
      joined_selection.selected_publication_id)
  AND membership.commit_identity=membership.fingerprint
  AND membership.snapshot_version=membership.published_version
  AND membership.snapshot_manifest_sha256=encode(membership.manifest_sha256,'hex');

-- A read-only bridge to the original Stage owner, not a new authorization or a copied write journal.
-- Keep inactive bindings visible so they cannot fall through to ordinary unqualified preparation.
CREATE VIEW stage_frozen_native_preparation_v AS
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
          AND NOT m.aborted AND m.snapshot_version IS NULL) IS TRUE AS eligible
FROM stage_import_write_bindings b
JOIN stage_import_manifests m USING(import_id)
LEFT JOIN stage_import_jobs j USING(import_id)
WHERE b.publication_mode='EXACT_VERSIONED';

-- The joined Native reread is a receipt, not another expectation or grant.
ALTER TABLE managed_source_prepare_invocations ADD COLUMN frozen_stage_observed_sha256 BYTEA;
ALTER TABLE managed_source_prepare_invocations ADD CONSTRAINT frozen_stage_observed_sha256_shape
    CHECK (frozen_stage_observed_sha256 IS NULL OR (
        state='DRAINED' AND octet_length(frozen_stage_observed_sha256)=32));

DO $migration$
DECLARE owner_schema TEXT := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE FUNCTION %1$I.protect_frozen_stage_joined_projection() RETURNS TRIGGER LANGUAGE plpgsql AS $body$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.frozen_stage_observed_sha256 IS NOT NULL THEN
            RAISE EXCEPTION 'Frozen Stage observation requires its original issued invocation';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.frozen_stage_observed_sha256 IS NOT NULL
        AND (NEW.frozen_stage_observed_sha256 IS DISTINCT FROM OLD.frozen_stage_observed_sha256
            OR NEW.execution_id IS DISTINCT FROM OLD.execution_id
            OR NEW.fingerprint IS DISTINCT FROM OLD.fingerprint
            OR NEW.request_sha256 IS DISTINCT FROM OLD.request_sha256
            OR NEW.response_sha256 IS DISTINCT FROM OLD.response_sha256) THEN
        RAISE EXCEPTION 'Original joined Stage projection cannot be changed';
    END IF;
    IF OLD.frozen_stage_observed_sha256 IS NULL AND NEW.frozen_stage_observed_sha256 IS NOT NULL
        AND (OLD.state<>'ISSUED' OR NOT EXISTS (
            SELECT 1 FROM %1$I.stage_frozen_native_preparation_v b
            JOIN %1$I.managed_source_publications p ON p.fingerprint=OLD.fingerprint
            JOIN %1$I.iceberg_object_owners o ON o.fingerprint=p.fingerprint
                AND o.ordinary_publication_fingerprint=p.fingerprint
            WHERE b.child_execution_id=OLD.execution_id AND p.execution_id=OLD.execution_id
                AND b.eligible AND b.table_id=p.table_id AND b.tenant_id=p.tenant_id
                AND b.base_version=p.base_version AND p.state='PREPARING'
                AND b.catalog_incarnation=p.catalog_incarnation AND b.catalog_revision=p.catalog_revision
                AND decode(b.projection_sha256,'hex')=NEW.frozen_stage_observed_sha256
        )) THEN
        RAISE EXCEPTION 'Joined Stage projection differs from its original ordinary writer';
    END IF;
    RETURN NEW;
END;
$body$
$definition$,owner_schema);
END;
$migration$;
CREATE TRIGGER protect_frozen_stage_joined_projection BEFORE INSERT OR UPDATE ON managed_source_prepare_invocations
    FOR EACH ROW EXECUTE FUNCTION protect_frozen_stage_joined_projection();

-- Preserve the original ACK guard for every other field; the dedicated trigger above protects the receipt.
DO $migration$
DECLARE owner_schema TEXT := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE OR REPLACE FUNCTION %1$I.retain_managed_source_exact_closure_ack() RETURNS trigger LANGUAGE plpgsql AS $body$
BEGIN
    IF EXISTS (SELECT 1 FROM %1$I.managed_source_exact_closure_intents i WHERE i.fingerprint=OLD.fingerprint)
        AND ((OLD.state='DRAINED' AND NEW IS DISTINCT FROM OLD)
            OR (to_jsonb(NEW)-'state'-'response_sha256'-'drained_at'-'frozen_stage_observed_sha256')
                IS DISTINCT FROM (to_jsonb(OLD)-'state'-'response_sha256'-'drained_at'-'frozen_stage_observed_sha256'))
        THEN RAISE EXCEPTION 'Original exact closure ACK is immutable';
    END IF;
    RETURN NEW;
END;
$body$
$definition$,owner_schema);
END;
$migration$;

-- The same sealed candidate must join the exact Native reread and the two official final objects.
CREATE VIEW stage_frozen_joined_source_v AS
SELECT p.execution_id, p.fingerprint, p.state, p.manifest_sha256, p.published_version,
       b.eligible, b.expected_rows, i.frozen_stage_observed_sha256
FROM stage_frozen_native_preparation_v b
JOIN managed_source_publications p ON p.execution_id=b.child_execution_id
    AND p.tenant_id=b.tenant_id AND p.table_id=b.table_id AND p.base_version=b.base_version
    AND p.catalog_name=b.catalog_name AND p.catalog_incarnation=b.catalog_incarnation
    AND p.catalog_revision=b.catalog_revision AND p.schema_name=b.schema_name AND p.table_name=b.table_name
JOIN iceberg_object_owners o ON o.fingerprint=p.fingerprint AND o.ordinary_publication_fingerprint=p.fingerprint
JOIN managed_source_exact_closure_seals s ON s.fingerprint=p.fingerprint AND s.manifest_relative_path=p.manifest_relative_path
JOIN managed_source_prepare_invocations i ON i.invocation_id=s.invocation_id AND i.fingerprint=p.fingerprint
    AND i.execution_id=p.execution_id AND i.state='DRAINED' AND i.response_sha256=s.response_sha256
    AND i.frozen_stage_observed_sha256=decode(b.projection_sha256,'hex')
JOIN write_commit_reserved_objects m ON m.fingerprint=p.fingerprint
    AND m.uri=p.dataset_uri||'/'||p.manifest_relative_path AND m.state='VERIFIED'
    AND m.sha256=p.manifest_sha256 AND m.storage_scope=p.exact_revision_scope_sha256
JOIN write_commit_reserved_objects t ON t.fingerprint=p.fingerprint
    AND t.uri=p.dataset_uri||'/'||ordinary_final_transaction_relative(p.fingerprint)
    AND t.state='VERIFIED' AND t.storage_scope=p.exact_revision_scope_sha256
WHERE p.state IN ('PREPARED','ACCEPTED');

DO $migration$
DECLARE owner_schema TEXT := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE FUNCTION %1$I.require_frozen_stage_source_acceptance() RETURNS TRIGGER LANGUAGE plpgsql AS $body$
BEGIN
    IF NEW.state='ACCEPTED' AND OLD.state IS DISTINCT FROM NEW.state
        AND EXISTS (SELECT 1 FROM %1$I.stage_frozen_native_preparation_v b
            WHERE b.child_execution_id=NEW.execution_id)
        AND NOT EXISTS (SELECT 1 FROM %1$I.stage_frozen_joined_source_v v
            WHERE v.execution_id=NEW.execution_id AND v.fingerprint=NEW.fingerprint
                AND v.state='PREPARED' AND v.eligible
                AND v.published_version=NEW.published_version AND v.manifest_sha256=NEW.manifest_sha256) THEN
        RAISE EXCEPTION 'Frozen Stage source requires the original joined Native FILE projection';
    END IF;
    RETURN NEW;
END;
$body$
$definition$,owner_schema);
END;
$migration$;
CREATE TRIGGER require_frozen_stage_source_acceptance BEFORE UPDATE ON managed_source_publications
    FOR EACH ROW EXECUTE FUNCTION require_frozen_stage_source_acceptance();
