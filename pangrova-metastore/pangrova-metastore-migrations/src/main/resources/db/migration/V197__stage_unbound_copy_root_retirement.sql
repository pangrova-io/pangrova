-- Exact retirement of this Stage import's own positive copy-root hold, never deletion authority.
-- The global UNKNOWN fence, original positive roots and all other reachability evidence stay intact.
-- Only imports sealed by this cohort may qualify. Historical manifests are not backfilled.
ALTER TABLE stage_import_manifests ADD COLUMN retirement_child_execution_id TEXT;

-- Byte-for-byte counterpart of StageImportRows.childExecutionId: UUID.nameUUIDFromBytes (v3).
CREATE FUNCTION stage_import_retirement_child_id(import_id UUID) RETURNS TEXT
LANGUAGE SQL IMMUTABLE STRICT AS $$
    WITH digest(value) AS (SELECT md5(convert_to('stage-import-write:'||import_id::TEXT,'UTF8')))
    SELECT substr(value,1,8)||'-'||substr(value,9,4)||'-3'||substr(value,14,3)||'-'
        ||substr('89ab',((get_byte(decode(value,'hex'),8)>>4)&3)+1,1)||substr(value,18,3)||'-'||substr(value,21,12)
    FROM digest
$$;

CREATE FUNCTION enroll_stage_copy_root_retirement() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        NEW.retirement_child_execution_id := stage_import_retirement_child_id(NEW.import_id);
    ELSIF OLD.retirement_child_execution_id IS DISTINCT FROM NEW.retirement_child_execution_id THEN
        RAISE EXCEPTION 'Stage copy root retirement cohort is immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER enroll_stage_copy_root_retirement BEFORE INSERT OR UPDATE ON stage_import_manifests
    FOR EACH ROW EXECUTE FUNCTION enroll_stage_copy_root_retirement();

CREATE TABLE stage_import_copy_root_retirements (
    import_id UUID PRIMARY KEY REFERENCES stage_import_manifests(import_id),
    tenant_id TEXT NOT NULL,
    manifest_sha256 CHAR(64) NOT NULL CHECK(manifest_sha256 ~ '^[a-f0-9]{64}$'),
    execution_id TEXT NOT NULL,
    child_execution_id TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    owner_incarnation TEXT NOT NULL,
    owner_fencing_token BIGINT NOT NULL CHECK(owner_fencing_token>0),
    prepared_roots BIGINT NOT NULL CHECK(prepared_roots>0),
    closed_attempts BIGINT NOT NULL CHECK(closed_attempts>0),
    resolved_transfers BIGINT NOT NULL CHECK(resolved_transfers>=0),
    retired_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(import_id,tenant_id) REFERENCES stage_import_manifests(import_id,tenant_id)
);

-- Terminal histories are append-only and can be much larger than the active workload.
-- Bound the witness lookup by exact owner/import rather than scanning the full-history ledgers.
CREATE INDEX stage_import_copy_retirement_attempts ON stage_import_copy_admissions(import_id,source_sha256,task_id);
CREATE INDEX stage_import_copy_retirement_transfers ON managed_blob_multipart_transfers(owner_id,source_sha256)
    WHERE owner_kind='STAGE_IMPORT';

-- All custody and closure evidence is the existing immutable relational evidence. Never infer
-- publication absence from a missing journal alone: the original public job must have cancelled
-- before crossing its child-submission barrier, and no write binding may ever have existed.
CREATE VIEW stage_import_unbound_copy_retirement_candidates AS
SELECT m.import_id,m.tenant_id,m.manifest_sha256,m.execution_id,
       m.retirement_child_execution_id AS child_execution_id,
       anchor.owner_id,anchor.owner_incarnation,anchor.fencing_token AS owner_fencing_token,
       roots.prepared_roots,attempts.closed_attempts,transfers.resolved_transfers
FROM stage_import_manifests m
JOIN stage_import_jobs j ON j.import_id=m.import_id AND j.tenant_id=m.tenant_id
    AND j.execution_id=m.execution_id AND j.principal=m.manifest_json->>'principal'
    AND j.manifest_sha256=m.manifest_sha256::TEXT
JOIN execution_anchor anchor ON anchor.execution_id=m.execution_id AND anchor.expires_at>clock_timestamp()
JOIN LATERAL (
    SELECT count(*) AS prepared_roots FROM stage_import_copy_receipts WHERE import_id=m.import_id
) roots ON roots.prepared_roots>0
JOIN LATERAL (
    SELECT count(*) AS closed_attempts FROM stage_import_copy_admissions WHERE import_id=m.import_id
) attempts ON attempts.closed_attempts>0
CROSS JOIN LATERAL (
    SELECT count(*) AS resolved_transfers FROM managed_blob_multipart_transfers
    WHERE owner_kind='STAGE_IMPORT' AND owner_id=m.import_id::TEXT
) transfers
WHERE m.retirement_child_execution_id IS NOT NULL AND m.aborted AND m.snapshot_version IS NULL
  AND j.cancel_requested AND NOT j.child_submission_started AND j.terminal IS DISTINCT FROM 'PUBLISHED'
  AND NOT EXISTS(SELECT 1 FROM stage_import_write_bindings WHERE import_id=m.import_id)
  AND NOT EXISTS(SELECT 1 FROM stage_import_snapshot_blob_roots WHERE import_id=m.import_id)
  AND NOT EXISTS(SELECT 1 FROM query_evidence_retention WHERE owner_kind='STAGE_IMPORT' AND owner_id=m.import_id::TEXT)
  AND NOT EXISTS(SELECT 1 FROM execution_anchor WHERE execution_id=m.retirement_child_execution_id)
  AND NOT EXISTS(SELECT 1 FROM query_state_journal WHERE query_id=m.retirement_child_execution_id)
  AND NOT EXISTS(SELECT 1 FROM write_commit_journal WHERE query_id=m.retirement_child_execution_id)
  AND NOT EXISTS(SELECT 1 FROM write_commit_receipts WHERE query_id=m.retirement_child_execution_id)
  AND NOT EXISTS(SELECT 1 FROM managed_source_publications WHERE execution_id=m.retirement_child_execution_id)
  -- Every admitted copy attempt must be terminal with its own exact original receipt.
  AND NOT EXISTS(
      SELECT 1 FROM stage_import_copy_admissions a WHERE a.import_id=m.import_id
      AND (a.execution_id<>m.execution_id OR a.manifest_sha256<>m.manifest_sha256
        OR a.closed_result_sha256 IS NULL
        OR a.closed_result_sha256<>encode(sha256(a.closed_result_bytes),'hex')
        OR (a.closed_succeeded AND NOT a.redeemed)))
  -- Retain every original prepared root; the exact preparation must belong to this import/source.
  AND NOT EXISTS(
      SELECT 1 FROM stage_import_copy_receipts r WHERE r.import_id=m.import_id
      AND NOT EXISTS(
        SELECT 1 FROM stage_import_copy_admissions a WHERE a.nonce_sha256=r.prepared_nonce_sha256
          AND a.import_id=r.import_id AND a.source_sha256=r.source_sha256 AND a.redeemed
          AND a.closed_result_sha256 IS NOT NULL))
  -- Terminal upload IDs belong to the original prepared object and two exact drained attempts,
  -- not merely an elapsed lease or a later latest-key observation.
  AND NOT EXISTS(
      SELECT 1 FROM managed_blob_multipart_transfers t
      WHERE t.owner_kind='STAGE_IMPORT' AND t.owner_id=m.import_id::TEXT
      AND (t.disposition IS NULL OR t.origin_execution_id<>m.execution_id
        OR NOT EXISTS(SELECT 1 FROM stage_import_copy_receipts r
            WHERE r.import_id=m.import_id AND r.source_sha256=t.source_sha256
              AND r.backend_sha256=t.backend_sha256 AND r.blob_tenant_scope=t.blob_tenant_scope
              AND r.content_sha256=t.content_sha256 AND r.content_bytes=t.content_bytes)
        OR NOT EXISTS(SELECT 1 FROM stage_import_copy_admissions a
            WHERE a.nonce_sha256=t.origin_nonce_sha256 AND a.import_id=m.import_id
              AND a.source_sha256=t.source_sha256 AND a.task_id=t.origin_task_id
              AND a.redeemed AND a.closed_result_sha256 IS NOT NULL)
        OR NOT EXISTS(SELECT 1 FROM stage_import_copy_admissions a
            WHERE a.import_id=m.import_id AND a.source_sha256=t.source_sha256
              AND a.task_id=t.resolved_task_id AND a.redeemed AND a.closed_result_sha256 IS NOT NULL)
        OR (t.disposition<>'ABORTED' AND t.resolved_task_id<>t.origin_task_id)));

CREATE FUNCTION validate_stage_copy_root_retirement() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    -- The normal application abort already owns the job, manifest and current execution fence.
    -- Retain the same lock order for an independent exact durable-row check.
    PERFORM 1 FROM stage_import_jobs WHERE import_id=NEW.import_id FOR UPDATE;
    PERFORM 1 FROM stage_import_manifests WHERE import_id=NEW.import_id FOR UPDATE;
    PERFORM 1 FROM execution_anchor WHERE execution_id=NEW.execution_id FOR SHARE;
    IF NOT EXISTS(SELECT 1 FROM stage_import_unbound_copy_retirement_candidates c
        WHERE c.import_id=NEW.import_id AND c.tenant_id=NEW.tenant_id
          AND c.manifest_sha256=NEW.manifest_sha256 AND c.execution_id=NEW.execution_id
          AND c.child_execution_id=NEW.child_execution_id AND c.owner_id=NEW.owner_id
          AND c.owner_incarnation=NEW.owner_incarnation AND c.owner_fencing_token=NEW.owner_fencing_token
          AND c.prepared_roots=NEW.prepared_roots AND c.closed_attempts=NEW.closed_attempts
          AND c.resolved_transfers=NEW.resolved_transfers) THEN
        RAISE EXCEPTION 'Stage copy root retirement lacks exact terminal custody evidence';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER validate_stage_copy_root_retirement BEFORE INSERT ON stage_import_copy_root_retirements
    FOR EACH ROW EXECUTE FUNCTION validate_stage_copy_root_retirement();
CREATE TRIGGER protect_stage_copy_root_retirement BEFORE UPDATE OR DELETE ON stage_import_copy_root_retirements
    FOR EACH ROW EXECUTE FUNCTION reject_managed_file_evidence_mutation();
CREATE TRIGGER protect_stage_copy_root_retirement_truncate BEFORE TRUNCATE ON stage_import_copy_root_retirements
    FOR EACH STATEMENT EXECUTE FUNCTION reject_managed_file_evidence_mutation();

-- The actual fenced JdbcStageImportStore.abort transition has already proved closed copies,
-- terminal uploads and current authority. Record only the independently qualifying subset, atomically.
-- Failure to qualify leaves the old root protection; it neither blocks ordinary abort nor creates a proof.
CREATE FUNCTION retain_stage_copy_root_retirement() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.retirement_child_execution_id IS NOT NULL THEN
        INSERT INTO stage_import_copy_root_retirements(import_id,tenant_id,manifest_sha256,execution_id,
            child_execution_id,owner_id,owner_incarnation,owner_fencing_token,prepared_roots,
            closed_attempts,resolved_transfers)
        SELECT import_id,tenant_id,manifest_sha256,execution_id,child_execution_id,
            owner_id,owner_incarnation,owner_fencing_token,prepared_roots,closed_attempts,resolved_transfers
        FROM stage_import_unbound_copy_retirement_candidates WHERE import_id=NEW.import_id;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER retain_stage_copy_root_retirement AFTER UPDATE OF aborted ON stage_import_manifests
    FOR EACH ROW WHEN(NEW.aborted AND NOT OLD.aborted) EXECUTE FUNCTION retain_stage_copy_root_retirement();

-- The new cohort's terminal copy set cannot gain a late admission, prepared root or child/snapshot
-- binding. Lock its manifest to serialize this invariant with the normal fenced abort.
CREATE FUNCTION reject_terminal_stage_copy_addition() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE parent UUID;
BEGIN
    IF TG_TABLE_NAME='managed_blob_multipart_transfers' THEN
        IF NEW.owner_kind<>'STAGE_IMPORT' THEN RETURN NEW; END IF;
        parent := NEW.owner_id::UUID;
    ELSE
        parent := NEW.import_id;
    END IF;
    PERFORM 1 FROM stage_import_manifests WHERE import_id=parent FOR SHARE;
    IF EXISTS(SELECT 1 FROM stage_import_manifests WHERE import_id=parent
            AND retirement_child_execution_id IS NOT NULL AND aborted) THEN
        RAISE EXCEPTION 'Terminal Stage copy custody cannot gain new evidence';
    END IF;
    RETURN NEW;
END;
$$;
DO $$
DECLARE evidence_table TEXT;
BEGIN
    FOREACH evidence_table IN ARRAY ARRAY[
        'stage_import_manifest_sources','stage_import_copy_admissions','stage_import_copy_receipts',
        'stage_import_write_bindings','stage_import_snapshot_blob_roots','managed_blob_multipart_transfers'
    ] LOOP
        EXECUTE format('CREATE TRIGGER reject_terminal_stage_copy_addition BEFORE INSERT ON %I '
            || 'FOR EACH ROW EXECUTE FUNCTION reject_terminal_stage_copy_addition()',evidence_table);
    END LOOP;
END;
$$;

-- This is a disposition of the exact original Stage copy root only. It does not replace
-- managed_file_reference_roots, waive global UNKNOWN, infer object ownership/version or permit GC.
CREATE VIEW stage_import_retired_copy_roots AS
SELECT r.import_id,r.tenant_id,r.source_sha256,r.blob_tenant_scope,r.content_sha256,r.content_bytes,
       r.backend_sha256,t.manifest_sha256,t.child_execution_id,t.retired_at
FROM stage_import_copy_receipts r JOIN stage_import_copy_root_retirements t
    ON r.import_id=t.import_id AND r.tenant_id=t.tenant_id;
