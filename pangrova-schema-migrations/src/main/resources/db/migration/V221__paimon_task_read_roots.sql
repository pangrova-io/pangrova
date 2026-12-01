-- Extend the existing exact per-task source-root authority to another accepted format.
-- The former FK proved that every already-retained fingerprint was Lance; no inferred receipt or drain.
ALTER TABLE managed_source_task_read_roots
    DROP CONSTRAINT managed_source_task_read_roots_fingerprint_fkey,
    DROP CONSTRAINT managed_source_task_read_roots_pkey,
    ADD COLUMN source_format TEXT NOT NULL DEFAULT 'LANCE'
        CHECK(source_format IN ('LANCE','PAIMON')),
    ADD COLUMN lance_fingerprint TEXT GENERATED ALWAYS AS
        (CASE WHEN source_format='LANCE' THEN fingerprint END) STORED
        REFERENCES managed_source_publications(fingerprint),
    ADD COLUMN paimon_fingerprint VARCHAR(64) GENERATED ALWAYS AS
        (CASE WHEN source_format='PAIMON' THEN fingerprint END) STORED
        REFERENCES paimon_catalog_publications(fingerprint),
    ADD PRIMARY KEY(issuance_event_id,source_format,fingerprint);

-- The old FK is the only migration-time classification proof. All new writers must name their format.
ALTER TABLE managed_source_task_read_roots ALTER COLUMN source_format DROP DEFAULT;

-- The active root index is explicitly namespaced by the accepted format.
DROP INDEX managed_source_task_read_active;
CREATE INDEX managed_source_task_read_active ON managed_source_task_read_roots(source_format,fingerprint)
    WHERE execution_drained_at IS NULL;

-- Share the exact historical acceptance proof between catalog and task-journal persistence.
-- This is a read-only projection of V178 authority, not another pointer or ownership ledger.
CREATE VIEW paimon_accepted_publication_inventory AS
SELECT h.*,p.reference_revision AS selected_revision,p.snapshot_id AS selected_snapshot,p.fingerprint,
       a.request_digest,a.membership_digest,s.member_count
FROM paimon_catalog_publications p
JOIN paimon_catalog_heads h ON h.table_uuid=p.table_uuid AND h.branch=p.branch
JOIN paimon_catalog_preparations a ON a.fingerprint=p.fingerprint
JOIN paimon_catalog_membership_seals s ON s.fingerprint=p.fingerprint
JOIN write_commit_receipts w ON w.commit_fingerprint=p.fingerprint
WHERE w.state='COMMITTED' AND w.published_version=p.snapshot_id AND w.manifest_sha256=a.request_digest
  AND w.tenant_id=h.tenant_id AND w.catalog_name=h.catalog_name
  AND w.table_name=h.schema_name || '.' || h.table_name
  AND w.base_snapshot_id=CASE WHEN p.parent_snapshot=0 THEN -1 ELSE p.parent_snapshot END
  AND h.snapshot_id>=p.snapshot_id;

-- Preserve existing Lance evidence bytes; the Paimon proof has its own exact typed member array.
CREATE OR REPLACE VIEW managed_source_task_drain_evidence AS
SELECT r.issuance_event_id,r.execution_id,r.task_id,r.owner_fencing_token,r.drained_at,
       CASE WHEN t.event_id IS NULL THEN 'MISSING_ISSUANCE'::TEXT
            WHEN (t.query_id=r.execution_id AND t.task_id=r.task_id
                AND t.owner_incarnation=r.owner_incarnation AND t.owner_fencing_token=r.owner_fencing_token
                AND t.admission_seal IS NOT NULL
                AND t.managed_source_reads @> jsonb_build_object('attemptSha256',r.attempt_sha256,
                    CASE WHEN r.source_format='LANCE' THEN 'memberships' ELSE 'paimonMemberships' END,
                    jsonb_build_array(jsonb_build_object('fingerprint',r.fingerprint))))
                IS NOT TRUE THEN 'MISMATCHED_ISSUANCE'::TEXT
            WHEN t.recovery_drain_receipt IS NOT NULL THEN 'RECEIPT_RECORDED'::TEXT
            ELSE 'PENDING_RECEIPT'::TEXT END AS issuance_state, r.source_format
FROM managed_source_task_read_roots r
LEFT JOIN task_state_journal t ON t.event_id=r.issuance_event_id
WHERE r.execution_drained_at IS NULL;

-- Retire and drain the same physical task root, with source_format now immutable as well.
CREATE OR REPLACE FUNCTION protect_managed_source_task_read_root() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.drained_at IS NOT NULL OR NEW.execution_drained_at IS NOT NULL THEN
            RAISE EXCEPTION 'New managed source reader must begin held';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP<>'UPDATE' THEN
        RAISE EXCEPTION 'Managed source reader evidence is irreversible';
    END IF;
    IF ROW(OLD.issuance_event_id,OLD.execution_id,OLD.task_id,OLD.owner_incarnation,
           OLD.owner_fencing_token,OLD.attempt_sha256,OLD.source_format,OLD.fingerprint,OLD.retained_at)
       IS DISTINCT FROM
       ROW(NEW.issuance_event_id,NEW.execution_id,NEW.task_id,NEW.owner_incarnation,
           NEW.owner_fencing_token,NEW.attempt_sha256,NEW.source_format,NEW.fingerprint,NEW.retained_at)
       OR (OLD.drained_at IS NOT NULL AND ROW(OLD.drained_at,OLD.drain_receipt_sha256)
           IS DISTINCT FROM ROW(NEW.drained_at,NEW.drain_receipt_sha256))
       OR (OLD.execution_drained_at IS NOT NULL
           AND OLD.execution_drained_at IS DISTINCT FROM NEW.execution_drained_at)
       OR (OLD.drained_at IS NULL AND NEW.execution_drained_at IS NOT NULL) THEN
        RAISE EXCEPTION 'Managed source reader identity or irreversible drain evidence differs';
    END IF;
    RETURN NEW;
END;
$$;
