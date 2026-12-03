-- Stage FILE retention depends on the original copy and provider transfer facts, not on
-- a later count of currently visible rows. Keep those facts positive and irreversible.
-- This migration neither releases historical roots nor enables physical blob collection.
CREATE FUNCTION protect_stage_copy_admission() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'Stage copy admission cannot be removed';
    END IF;
    IF TG_OP='UPDATE' THEN
        IF ROW(OLD.nonce_sha256,OLD.import_id,OLD.source_sha256,OLD.manifest_sha256,OLD.attempt_json,
               OLD.execution_id,OLD.task_id,OLD.owner_id,OLD.owner_incarnation,OLD.owner_fencing_token,OLD.deadline_epoch_ms)
           IS DISTINCT FROM
           ROW(NEW.nonce_sha256,NEW.import_id,NEW.source_sha256,NEW.manifest_sha256,NEW.attempt_json,
               NEW.execution_id,NEW.task_id,NEW.owner_id,NEW.owner_incarnation,NEW.owner_fencing_token,NEW.deadline_epoch_ms)
           OR (OLD.redeemed AND NOT NEW.redeemed)
           OR (OLD.closed_result_sha256 IS NOT NULL AND
               ROW(OLD.redeemed,OLD.closed_result_sha256,OLD.closed_succeeded,OLD.closed_result_bytes,OLD.closed_kind)
               IS DISTINCT FROM
               ROW(NEW.redeemed,NEW.closed_result_sha256,NEW.closed_succeeded,NEW.closed_result_bytes,NEW.closed_kind)) THEN
            RAISE EXCEPTION 'Stage copy admission identity and terminal evidence are immutable';
        END IF;
        IF OLD.closed_result_sha256 IS NOT NULL THEN RETURN NEW; END IF;
    END IF;
    IF NEW.closed_result_sha256 IS NOT NULL AND
       (NEW.closed_result_sha256<>encode(sha256(NEW.closed_result_bytes),'hex')
        OR (NEW.closed_succeeded AND NOT NEW.redeemed)) THEN
        RAISE EXCEPTION 'Stage copy terminal receipt differs from its closed result';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_stage_copy_admission BEFORE INSERT OR UPDATE OR DELETE ON stage_import_copy_admissions
    FOR EACH ROW EXECUTE FUNCTION protect_stage_copy_admission();

-- A prepared content/backend root is permanent. The same object can be reverified by a
-- replacement attempt after the old verifier has drained. Its original prepared nonce and
-- governed URI stay unchanged; once a successful joined result is recorded, nothing may replace it.
CREATE FUNCTION protect_stage_copy_receipt() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Stage copy receipt cannot be removed'; END IF;
    IF ROW(OLD.import_id,OLD.tenant_id,OLD.source_sha256,OLD.blob_tenant_scope,OLD.content_sha256,
           OLD.content_bytes,OLD.mime_type,OLD.backend_sha256,OLD.prepared_nonce_sha256)
       IS DISTINCT FROM
       ROW(NEW.import_id,NEW.tenant_id,NEW.source_sha256,NEW.blob_tenant_scope,NEW.content_sha256,
           NEW.content_bytes,NEW.mime_type,NEW.backend_sha256,NEW.prepared_nonce_sha256)
       OR (OLD.governed_file_uri IS NOT NULL AND OLD.governed_file_uri IS DISTINCT FROM NEW.governed_file_uri)
       OR (OLD.joined_result_sha256 IS NOT NULL AND
           ROW(OLD.verified_nonce_sha256,OLD.joined_nonce_sha256,OLD.joined_result_sha256)
           IS DISTINCT FROM ROW(NEW.verified_nonce_sha256,NEW.joined_nonce_sha256,NEW.joined_result_sha256)) THEN
        RAISE EXCEPTION 'Stage copy receipt content and joined evidence are immutable';
    END IF;
    IF NEW.verified_nonce_sha256 IS DISTINCT FROM OLD.verified_nonce_sha256 AND
       (NOT EXISTS (SELECT 1 FROM stage_import_copy_admissions a
            WHERE a.nonce_sha256=NEW.verified_nonce_sha256 AND a.import_id=NEW.import_id
              AND a.source_sha256=NEW.source_sha256 AND a.redeemed AND a.closed_result_sha256 IS NULL)
        OR (OLD.verified_nonce_sha256 IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM stage_import_copy_admissions a WHERE a.nonce_sha256=OLD.verified_nonce_sha256
              AND a.import_id=OLD.import_id AND a.source_sha256=OLD.source_sha256
              AND a.closed_result_sha256 IS NOT NULL))) THEN
        RAISE EXCEPTION 'Stage copy replacement verifier requires its exact drained predecessor';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_stage_copy_receipt BEFORE UPDATE OR DELETE ON stage_import_copy_receipts
    FOR EACH ROW EXECUTE FUNCTION protect_stage_copy_receipt();

-- The production writer records the successful receipt, then closes the exact attempt in the
-- same transaction. Check their final relational closure at commit, not midway through that transaction.
-- Legacy rows are not reconstructed or promoted by this constraint trigger.
CREATE FUNCTION require_stage_copy_receipt_lineage() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM stage_import_copy_admissions a JOIN stage_import_manifests m USING(import_id)
            WHERE a.nonce_sha256=NEW.prepared_nonce_sha256 AND a.import_id=NEW.import_id
              AND a.source_sha256=NEW.source_sha256 AND a.redeemed AND a.manifest_sha256=m.manifest_sha256)
       OR (NEW.verified_nonce_sha256 IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM stage_import_copy_admissions a JOIN stage_import_manifests m USING(import_id)
            WHERE a.nonce_sha256=NEW.verified_nonce_sha256 AND a.import_id=NEW.import_id
              AND a.source_sha256=NEW.source_sha256 AND a.redeemed AND a.manifest_sha256=m.manifest_sha256))
       OR (NEW.joined_result_sha256 IS NOT NULL AND (
            NEW.joined_nonce_sha256 IS DISTINCT FROM NEW.verified_nonce_sha256 OR NOT EXISTS (
                SELECT 1 FROM stage_import_copy_admissions a JOIN stage_import_manifests m USING(import_id)
                WHERE a.nonce_sha256=NEW.joined_nonce_sha256 AND a.import_id=NEW.import_id
                  AND a.source_sha256=NEW.source_sha256 AND a.redeemed AND a.manifest_sha256=m.manifest_sha256
                  AND a.closed_kind='RESULT' AND a.closed_succeeded
                  AND a.closed_result_sha256=NEW.joined_result_sha256
                  AND a.closed_result_sha256=encode(sha256(a.closed_result_bytes),'hex')))) THEN
        RAISE EXCEPTION 'Stage copy receipt lacks exact joined attempt lineage';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER require_stage_copy_receipt_lineage AFTER INSERT OR UPDATE ON stage_import_copy_receipts
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION require_stage_copy_receipt_lineage();

CREATE TRIGGER protect_stage_snapshot_blob_root BEFORE UPDATE OR DELETE ON stage_import_snapshot_blob_roots
    FOR EACH ROW EXECUTE FUNCTION reject_managed_file_evidence_mutation();

-- Stage retains child redo until its exact associated import reaches a terminal publication/abort.
-- Other workflow holds keep their existing lifecycle. The original store releases a Stage hold only
-- after the manifest has transitioned in the same transaction; it must not be removed earlier.
CREATE FUNCTION protect_stage_query_evidence_hold() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' THEN
        IF OLD.owner_kind='STAGE_IMPORT' OR NEW.owner_kind='STAGE_IMPORT' THEN
            RAISE EXCEPTION 'Stage child query evidence hold identity is immutable';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.owner_kind='STAGE_IMPORT' AND NOT EXISTS (
        SELECT 1 FROM stage_import_manifests m JOIN stage_import_write_bindings b USING(import_id)
        WHERE m.import_id::TEXT=OLD.owner_id AND b.child_execution_id=OLD.execution_id
          AND (m.aborted OR m.snapshot_version IS NOT NULL)) THEN
        RAISE EXCEPTION 'Stage child query evidence is retained until terminal reconciliation';
    END IF;
    RETURN OLD;
END;
$$;
CREATE TRIGGER protect_stage_query_evidence_hold BEFORE UPDATE OR DELETE ON query_evidence_retention
    FOR EACH ROW EXECUTE FUNCTION protect_stage_query_evidence_hold();

-- Row-level immutability is not sufficient for a retention proof: TRUNCATE is a distinct operation.
DO $$
DECLARE evidence_table TEXT;
BEGIN
    FOREACH evidence_table IN ARRAY ARRAY[
        'stage_import_manifests','stage_import_manifest_sources','stage_import_copy_admissions',
        'stage_import_copy_receipts','stage_import_write_bindings','stage_import_snapshot_blob_roots',
        'managed_blob_multipart_transfers','query_evidence_retention'
    ] LOOP
        EXECUTE format('CREATE TRIGGER retain_stage_evidence_on_truncate BEFORE TRUNCATE ON %I '
            || 'FOR EACH STATEMENT EXECUTE FUNCTION reject_managed_file_evidence_mutation()',evidence_table);
    END LOOP;
END;
$$;

-- The write redo journal already has a statement-level guard (V58). Preserve the other
-- half of the exact deferred workflow evidence while a retained query owner exists.
CREATE FUNCTION retain_deferred_query_evidence_on_truncate() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM query_evidence_retention) THEN
        RAISE EXCEPTION 'Query evidence retained by an exact deferred workflow';
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER retain_stage_query_evidence_on_truncate BEFORE TRUNCATE ON query_state_journal
    FOR EACH STATEMENT EXECUTE FUNCTION retain_deferred_query_evidence_on_truncate();
