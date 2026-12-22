-- Begin ordinary query admission only for the single claimed exact Stage child.
-- Query orchestration and redo require the original admitted SQL and issued Worker.
-- An exact pending write can reserve its original source; that is not proof of publication.
DO $migration$
DECLARE owner_schema TEXT := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE OR REPLACE FUNCTION %1$I.reject_unqualified_stage_exact_child() RETURNS TRIGGER
LANGUAGE plpgsql AS $body$
DECLARE child TEXT;
DECLARE original_owner TEXT;
DECLARE original_incarnation TEXT;
DECLARE original_principal TEXT;
DECLARE original_import UUID;
DECLARE original_manifest TEXT;
DECLARE original_intent JSONB;
DECLARE original_tenant TEXT;
DECLARE original_worker TEXT;
DECLARE accepted_sql BOOLEAN;
DECLARE owned_child BOOLEAN;
DECLARE issued_writer BOOLEAN;
DECLARE cancellation_requested BOOLEAN;
BEGIN
    IF TG_TABLE_NAME IN ('execution_anchor','managed_source_publications') THEN
        child := NEW.execution_id;
    ELSE
        child := NEW.query_id;
    END IF;
    PERFORM pg_advisory_xact_lock(207578820,hashtext(child));
    IF NOT EXISTS(SELECT 1 FROM %1$I.stage_import_write_bindings WHERE child_execution_id=child
                  AND publication_mode='EXACT_VERSIONED') THEN
        RETURN NEW;
    END IF;

    SELECT a.owner_id,a.owner_incarnation,j.principal,j.import_id,m.manifest_sha256,b.binding_json,
            m.tenant_id,j.frozen_native_write_claim->>'workerId',j.cancel_requested
        INTO original_owner,original_incarnation,original_principal,original_import,original_manifest,
             original_intent,original_tenant,original_worker,cancellation_requested
    FROM %1$I.stage_import_write_bindings b
    JOIN %1$I.stage_import_manifests m USING(import_id)
    JOIN %1$I.stage_import_jobs j USING(import_id)
    JOIN %1$I.execution_anchor a ON a.execution_id=m.execution_id
    JOIN %1$I.query_evidence_retention h ON h.execution_id=b.child_execution_id
        AND h.owner_kind='STAGE_IMPORT' AND h.owner_id=j.import_id::text
    WHERE b.child_execution_id=child AND b.publication_mode='EXACT_VERSIONED'
        AND j.execution_id=m.execution_id AND j.tenant_id=m.tenant_id
        AND j.manifest_sha256=m.manifest_sha256 AND j.child_submission_started
        AND j.frozen_native_write_claim->>'childExecutionId'=b.child_execution_id
        AND j.frozen_native_write_claim->>'rowManifestSha256'=b.binding_json->>'rowManifestSha256'
        AND j.principal=m.manifest_json->>'principal'
        AND j.terminal IS NULL AND NOT m.aborted AND m.snapshot_version IS NULL
        AND a.expires_at>clock_timestamp() AND a.recovery_drain_state<>2;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Private exact Stage intent has no qualified child admission';
    END IF;

    IF cancellation_requested THEN
        -- A cancellation arriving after a durable accepted write cannot erase the original result.
        -- FINISHED and ABORTED are still admitted only through their original evidence below.
        IF TG_TABLE_NAME='query_state_journal' THEN
            IF NEW.state NOT IN ('FAILED','CANCELLED','FINISHED') THEN
                RAISE EXCEPTION 'Cancelled Stage child can only record its execution exit';
            END IF;
        ELSIF TG_TABLE_NAME<>'write_commit_receipts' THEN
            RAISE EXCEPTION 'Cancelled Stage child cannot initiate a new write phase';
        ELSIF NEW.state<>'ABORTED' THEN
            RAISE EXCEPTION 'Cancelled Stage child cannot issue a new write receipt';
        END IF;
    END IF;

    SELECT EXISTS (
        SELECT 1 FROM %1$I.execution_anchor child_owner WHERE child_owner.execution_id=child
            AND child_owner.owner_id=original_owner AND child_owner.owner_incarnation=original_incarnation
            AND child_owner.expires_at>clock_timestamp() AND child_owner.recovery_drain_state<>2
    ) INTO owned_child;

    IF TG_TABLE_NAME='execution_anchor' THEN
        IF NEW.owner_id=original_owner AND NEW.owner_incarnation=original_incarnation THEN
            RETURN NEW;
        END IF;
    ELSIF TG_TABLE_NAME='query_state_journal' THEN
        IF NEW.state='QUEUED' AND NEW.coordinator_id=original_owner AND NEW.principal=original_principal
            AND NEW.acceptance_receipt_json IS NOT NULL
            AND encode(sha256(convert_to(NEW.sql_text,'UTF8')),'hex')=original_intent->>'sqlSha256'
            AND NEW.idempotency_key_digest=encode(sha256(convert_to(
                'stage-import-child:'||original_import,'UTF8')),'hex')
            AND NEW.request_fingerprint=encode(sha256(convert_to(
                'stage-import-child-v1:'||original_manifest||':'||(original_intent->>'sqlSha256')
                ||':'||(original_intent->>'rowManifestSha256'),'UTF8')),'hex')
            AND owned_child THEN
            RETURN NEW;
        END IF;
    END IF;
    SELECT EXISTS (
        SELECT 1 FROM %1$I.query_state_journal q
        WHERE q.query_id=child AND q.state='QUEUED' AND q.principal=original_principal
            AND q.acceptance_receipt_json IS NOT NULL
            AND encode(sha256(convert_to(q.sql_text,'UTF8')),'hex')=original_intent->>'sqlSha256'
            AND q.idempotency_key_digest=encode(sha256(convert_to(
                'stage-import-child:'||original_import,'UTF8')),'hex')
            AND q.request_fingerprint=encode(sha256(convert_to(
                'stage-import-child-v1:'||original_manifest||':'||(original_intent->>'sqlSha256')
                ||':'||(original_intent->>'rowManifestSha256'),'UTF8')),'hex')
    ) INTO accepted_sql;

    IF owned_child AND accepted_sql THEN
        IF TG_TABLE_NAME='query_state_journal' THEN
            IF NEW.state='FINISHED' AND NEW.coordinator_id=original_owner AND NEW.acceptance_receipt_json IS NULL
                AND EXISTS (
                    SELECT 1 FROM %1$I.stage_frozen_joined_source_v v
                    JOIN %1$I.write_commit_receipts r ON r.query_id=v.execution_id
                        AND r.commit_fingerprint=v.fingerprint AND r.state='COMMITTED'
                        AND r.manifest_sha256=v.manifest_sha256 AND r.published_version=v.published_version
                    WHERE v.execution_id=child AND v.state='ACCEPTED'
                ) THEN
                RETURN NEW;
            END IF;
            IF NEW.coordinator_id=original_owner AND NEW.acceptance_receipt_json IS NULL
                AND NEW.state IN ('PLANNING','SCHEDULING','RUNNING','FINISHING','FAILED','CANCELLED') THEN
                RETURN NEW;
            END IF;
        ELSIF TG_TABLE_NAME='write_commit_journal' THEN
            SELECT EXISTS (
                SELECT 1 FROM %1$I.task_state_journal t
                JOIN %1$I.execution_anchor g ON g.execution_id=t.query_id
                WHERE t.query_id=child AND t.worker_id=original_worker AND t.state='SCHEDULED'
                    AND t.coordinator_id=g.owner_id AND t.owner_incarnation=g.owner_incarnation
                    AND t.owner_fencing_token=g.fencing_token AND t.admission_seal IS NOT NULL
            ) INTO issued_writer;
            IF issued_writer AND NEW.state='PENDING' AND NEW.write_mode='INSERT'
                    AND NEW.tenant_id=original_tenant AND NEW.principal=original_principal
                    AND NEW.catalog_name=original_intent->>'catalogName'
                    AND NEW.table_name=(original_intent->>'schemaName')||'.'||(original_intent->>'tableName')
                    AND NEW.base_snapshot_id=(original_intent->>'baseVersion')::bigint
                    AND NEW.owner_id=original_owner AND NEW.owner_incarnation=original_incarnation
                    AND NEW.copy_claim_key IS NULL AND NEW.cdc_stream_id IS NULL
                    AND NEW.published_version IS NULL AND NEW.manifest_sha256 IS NULL
                    AND EXISTS (
                        SELECT 1 FROM %1$I.execution_anchor a WHERE a.execution_id=child
                            AND a.fencing_token=NEW.execution_fencing_token
                    ) THEN
                RETURN NEW;
            END IF;
        ELSIF TG_TABLE_NAME='managed_source_publications' THEN
            IF NEW.state='PREPARING'
                AND NEW.tenant_id=original_tenant
                AND NEW.catalog_name=original_intent->>'catalogName'
                AND NEW.catalog_incarnation=original_intent->>'catalogIncarnation'
                AND NEW.catalog_revision=(original_intent->>'catalogRevision')::bigint
                AND NEW.schema_name=original_intent->>'schemaName'
                AND NEW.table_name=original_intent->>'tableName'
                AND NEW.table_id=original_intent->>'physicalTableId'
                AND NEW.base_version=(original_intent->>'baseVersion')::bigint
                AND NEW.published_version=NEW.base_version+1
                AND NEW.manifest_relative_path='_pangrova/prepared/'||NEW.fingerprint||'.manifest'
                AND NEW.manifest_sha256 IS NULL
                AND EXISTS (
                    SELECT 1 FROM %1$I.write_commit_journal w
                    JOIN %1$I.execution_anchor a ON a.execution_id=w.query_id
                    WHERE w.query_id=child AND w.state='PENDING' AND w.write_mode='INSERT'
                        AND w.commit_fingerprint=NEW.fingerprint AND w.tenant_id=NEW.tenant_id
                        AND w.principal=original_principal AND w.catalog_name=NEW.catalog_name
                        AND w.table_name=NEW.schema_name||'.'||NEW.table_name
                        AND w.base_snapshot_id=NEW.base_version
                        AND w.owner_id=NEW.intent_owner_id AND w.owner_incarnation=NEW.intent_owner_incarnation
                        AND w.execution_fencing_token=NEW.intent_owner_token AND a.fencing_token=NEW.intent_owner_token
                        AND a.owner_id=NEW.intent_owner_id AND a.owner_incarnation=NEW.intent_owner_incarnation
                ) THEN
                RETURN NEW;
            END IF;
        ELSIF TG_TABLE_NAME='write_commit_receipts' THEN
            IF NEW.state='COMMITTED' AND NOT NEW.copy_write AND NOT NEW.cdc_write
                AND NEW.tenant_id=original_tenant AND NEW.write_mode='INSERT'
                AND NEW.catalog_name=original_intent->>'catalogName'
                AND NEW.table_name=(original_intent->>'schemaName')||'.'||(original_intent->>'tableName')
                AND NEW.base_snapshot_id=(original_intent->>'baseVersion')::bigint
                AND EXISTS (
                    SELECT 1 FROM %1$I.stage_frozen_joined_source_v v
                    WHERE v.execution_id=child AND v.fingerprint=NEW.commit_fingerprint AND v.state='ACCEPTED'
                        AND v.published_version=NEW.published_version AND v.manifest_sha256=NEW.manifest_sha256
                ) THEN
                RETURN NEW;
            END IF;
            -- The normal receipt trigger follows the exact accepted redo; no standalone receipt authority.
            IF NEW.state IN ('PENDING','ABORTED') AND NOT NEW.copy_write AND NOT NEW.cdc_write
                AND NEW.published_version IS NULL AND NEW.manifest_sha256 IS NULL
                AND EXISTS (
                    SELECT 1 FROM %1$I.write_commit_journal w WHERE w.query_id=child
                        AND w.commit_fingerprint=NEW.commit_fingerprint AND w.state=NEW.state
                        AND w.tenant_id=NEW.tenant_id AND w.catalog_name=NEW.catalog_name
                        AND w.table_name=NEW.table_name AND w.base_snapshot_id=NEW.base_snapshot_id
                        AND w.write_mode=NEW.write_mode AND w.principal=original_principal
                ) THEN
                RETURN NEW;
            END IF;
        END IF;
    END IF;
    RAISE EXCEPTION 'Private exact Stage intent cannot enter this unqualified child phase';
END;
$body$
$definition$,owner_schema);
END;
$migration$;
