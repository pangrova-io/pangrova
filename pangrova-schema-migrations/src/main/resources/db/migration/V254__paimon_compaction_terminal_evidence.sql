-- Retained Paimon maintenance must use the existing physical stage evidence and
-- logical maintenance run, not a second operation journal. V251/V252 ordinary
-- preparation and reservation gates still forbid compaction writes. This is a
-- settlement and terminal consistency fence, not a physical publication grant.
CREATE FUNCTION require_paimon_compaction_worker_page() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.settled_at IS NULL OR NOT EXISTS (SELECT 1 FROM paimon_compaction_admissions a
        WHERE a.run_id=NEW.run_id) THEN RETURN NEW; END IF;
    IF NEW.group_count<>(SELECT count(*) FROM compaction_group_attempts g
        WHERE g.run_id=NEW.run_id AND g.page_ordinal=NEW.page_ordinal)
        OR EXISTS (SELECT 1 FROM compaction_group_attempts g
          LEFT JOIN compaction_group_worker_issuances i USING(run_id,page_ordinal,group_ordinal)
          WHERE g.run_id=NEW.run_id AND g.page_ordinal=NEW.page_ordinal
            AND (g.settled_at IS NULL OR i.drained_at IS NULL OR NOT EXISTS (
              SELECT 1 FROM task_state_journal t WHERE t.query_id=i.run_id::text AND t.task_id=i.task_id
                 AND t.compaction_stage_output->>'issuanceEventId'=i.issuance_event_id::text
                 AND (t.compaction_stage_output->>'receiptReference',
                      t.compaction_stage_output->>'outputInventorySha256',
                      (t.compaction_stage_output->>'outputFiles')::integer,
                      (t.compaction_stage_output->>'outputBytes')::bigint)
                   = (g.receipt_reference,g.output_inventory_sha256::text,g.output_file_count,g.output_bytes)))) THEN
        RAISE EXCEPTION 'Retained Paimon page requires every original staged receipt and physical Worker drain';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER paimon_compaction_worker_page BEFORE UPDATE OF settled_at ON compaction_pages
    FOR EACH ROW EXECUTE FUNCTION require_paimon_compaction_worker_page();

-- At publication the journal's original stage output may have been retired
-- after settlement. The V249/V254 settlement fenced durable group receipts and
-- issuance drain remain immutable. Check the full contiguous page sequence,
-- including the final cursor, against the original retained plan.
CREATE FUNCTION paimon_compaction_worker_completion(admission paimon_compaction_admissions)
RETURNS boolean LANGUAGE sql STABLE AS $$
    WITH pages AS (
        SELECT p.*,r.table_id AS admitted_table_id,h.table_uuid AS physical_table_uuid,h.table_root,h.schema_fingerprint,
            lag(p.page_content->'next') OVER (ORDER BY p.page_ordinal) AS previous_cursor,
            row_number() OVER (ORDER BY p.page_ordinal) AS position,
            count(*) OVER () AS total
        FROM compaction_pages p JOIN table_control_maintenance_run r ON r.run_id=p.run_id
        JOIN paimon_catalog_publications parent ON parent.fingerprint=(admission).parent_fingerprint
        JOIN paimon_catalog_heads h ON h.table_uuid=parent.table_uuid AND h.branch=parent.branch
        WHERE p.run_id=(admission).run_id
    )
    SELECT EXISTS (SELECT 1 FROM pages WHERE page_ordinal=0 AND group_count>0)
      AND NOT EXISTS (
        SELECT 1 FROM pages p
        WHERE p.settled_at IS NULL
           OR p.page_content->'cursor'->'plan'->'run'->>'runId' IS DISTINCT FROM (admission).run_id::text
           OR p.page_content->'cursor'->'plan'->'run'->>'tableId' IS DISTINCT FROM p.admitted_table_id::text
           OR p.page_content->'cursor'->'plan'->'table'->>'format' IS DISTINCT FROM 'PAIMON'
           OR p.page_content->'cursor'->'plan'->'table'->>'formatTableUuid' IS DISTINCT FROM p.physical_table_uuid::text
           OR p.page_content->'cursor'->'plan'->'table'->>'location' IS DISTINCT FROM p.table_root
           OR p.page_content->'cursor'->'plan'->'table'->>'schemaFingerprint' IS DISTINCT FROM p.schema_fingerprint
           OR p.page_content->'cursor'->'plan'->'source'->>'format' IS DISTINCT FROM 'PAIMON'
           OR p.page_content->'cursor'->'plan'->'source'->>'token' IS DISTINCT FROM (admission).version_before
           OR p.page_content->'cursor'->'plan'->'run'->>'holder' IS DISTINCT FROM (admission).lease_holder
           OR p.page_content->'cursor'->'plan'->'run'->>'epoch' IS DISTINCT FROM (admission).lease_epoch::text
           OR p.page_content->'cursor'->'plan'->'run'->>'versionBefore' IS DISTINCT FROM (admission).version_before
           OR p.page_content->'cursor'->>'ordinal' IS DISTINCT FROM p.page_ordinal::text
           OR p.plan_fingerprint IS DISTINCT FROM p.page_content->'cursor'->'plan'->>'fingerprint'
           OR p.group_count IS DISTINCT FROM jsonb_array_length(p.page_content->'groups')
           OR (p.position=1 AND p.page_ordinal<>0)
           OR (p.position>1 AND p.previous_cursor IS DISTINCT FROM p.page_content->'cursor')
           OR (p.position=p.total AND p.page_content->'next' IS DISTINCT FROM 'null'::jsonb)
           OR (p.position<p.total AND p.page_content->'next' = 'null'::jsonb)
           OR p.group_count<>(SELECT count(*) FROM compaction_group_attempts g
                 WHERE g.run_id=p.run_id AND g.page_ordinal=p.page_ordinal)
           OR EXISTS (SELECT 1 FROM compaction_group_attempts g
               LEFT JOIN compaction_group_worker_issuances i USING(run_id,page_ordinal,group_ordinal)
               WHERE g.run_id=p.run_id AND g.page_ordinal=p.page_ordinal
                 AND (g.settled_at IS NULL OR i.drained_at IS NULL
                      OR g.receipt_reference IS NULL OR g.output_inventory_sha256 IS NULL
                      OR g.output_file_count IS NULL OR g.output_bytes IS NULL)))
$$;

-- A successful retained maintenance terminal operation must match its exact
-- accepted successor. No-op completion requires a separate independently
-- verified SDK no-work path and is deliberately not inferred from empty pages.
CREATE FUNCTION paimon_compaction_terminal_matches(accepted paimon_catalog_publications,
    terminal table_control_maintenance_run) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (SELECT 1 FROM paimon_compaction_admissions a
        JOIN paimon_catalog_owners o ON o.compaction_fingerprint=a.fingerprint AND o.fingerprint=a.fingerprint
        JOIN paimon_catalog_publications parent ON parent.fingerprint=a.parent_fingerprint
        JOIN paimon_catalog_preparations prepared ON prepared.fingerprint=a.fingerprint
        JOIN paimon_catalog_membership_seals seal ON seal.fingerprint=a.fingerprint
        JOIN paimon_catalog_heads h ON h.table_uuid=parent.table_uuid AND h.branch=parent.branch
        WHERE a.fingerprint=(accepted).fingerprint AND a.run_id=(terminal).run_id
          AND (accepted).table_uuid=parent.table_uuid AND (accepted).branch=parent.branch
          AND (accepted).parent_revision=parent.reference_revision AND (accepted).parent_snapshot=parent.snapshot_id
          AND (terminal).state='SUCCEEDED' AND (terminal).operation IN ('COMPACT','OPTIMIZE')
          AND (terminal).actor=a.actor AND (terminal).version_before=a.version_before
          AND (terminal).details->>'maintenance_tenant'=h.tenant_id
          AND (terminal).details->>'lease_holder'=a.lease_holder
          AND (terminal).details->>'lease_epoch'=a.lease_epoch::text
          AND (terminal).finished_at IS NOT NULL AND (terminal).finished_at>=(terminal).started_at
          AND (terminal).version_after='paimon-publication-v1:'||(accepted).reference_revision::text||':'
            ||(accepted).fingerprint||':'||encode(prepared.request_digest,'hex')||':'
            ||encode(prepared.membership_digest,'hex')||':'||seal.member_count::text
          AND paimon_compaction_worker_completion(a))
$$;

CREATE FUNCTION guard_paimon_compaction_terminal_run() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    accepted paimon_catalog_publications%ROWTYPE;
    expiry TIMESTAMPTZ;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM paimon_compaction_admissions a WHERE a.run_id=OLD.run_id) THEN
        IF TG_OP='DELETE' THEN RETURN OLD; END IF;
        RETURN NEW;
    END IF;
    SELECT p.* INTO accepted FROM paimon_compaction_admissions a
        JOIN paimon_catalog_publications p ON p.fingerprint=a.fingerprint WHERE a.run_id=OLD.run_id;
    IF NOT FOUND THEN
        IF TG_OP='DELETE' THEN RETURN OLD; END IF;
        IF NEW.state='SUCCEEDED' THEN
            RAISE EXCEPTION 'Retained Paimon success requires its exact accepted successor';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' OR OLD.state<>'RUNNING' OR ROW(OLD.run_id,OLD.table_id,OLD.operation,OLD.mode,
        OLD.version_before,OLD.actor,OLD.started_at) IS DISTINCT FROM ROW(NEW.run_id,NEW.table_id,
        NEW.operation,NEW.mode,NEW.version_before,NEW.actor,NEW.started_at)
        OR NOT (OLD.details <@ NEW.details) OR NOT paimon_compaction_terminal_matches(accepted,NEW) THEN
        RAISE EXCEPTION 'Paimon accepted maintenance terminal evidence is exact and immutable';
    END IF;
    SELECT l.expires_at INTO expiry FROM distributed_lease l
      WHERE l.lease_key='table-maintenance:'||NEW.table_id::text
        AND l.holder_id=NEW.details->>'lease_holder' AND l.epoch::text=NEW.details->>'lease_epoch'
      FOR SHARE OF l;
    IF NOT FOUND OR expiry<=clock_timestamp() THEN
        RAISE EXCEPTION 'Paimon compaction terminal requires its unexpired original lease';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER paimon_compaction_terminal_immutable BEFORE UPDATE OR DELETE ON table_control_maintenance_run
    FOR EACH ROW EXECUTE FUNCTION guard_paimon_compaction_terminal_run();

-- Deferred decision: the accepted successor, pointer CAS and terminal run
-- must be in one publication transaction. An ordinary write follows V178/V252.
CREATE FUNCTION verify_paimon_compaction_publication_atomic() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM paimon_compaction_admissions a WHERE a.fingerprint=NEW.fingerprint)
      AND (NOT EXISTS (SELECT 1 FROM paimon_compaction_admissions a
             JOIN table_control_maintenance_run r ON r.run_id=a.run_id
             WHERE a.fingerprint=NEW.fingerprint AND paimon_compaction_terminal_matches(NEW,r))
           OR NOT EXISTS (SELECT 1 FROM paimon_catalog_heads h WHERE h.table_uuid=NEW.table_uuid
                 AND h.branch=NEW.branch AND h.reference_revision=NEW.reference_revision
                 AND h.accepted_revision=NEW.reference_revision AND h.snapshot_id=NEW.snapshot_id)) THEN
        RAISE EXCEPTION 'Paimon compaction pointer and exact terminal run must commit together';
    END IF;
    RETURN NEW;
END $$;
CREATE CONSTRAINT TRIGGER paimon_compaction_publication_atomic AFTER INSERT ON paimon_catalog_publications
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION verify_paimon_compaction_publication_atomic();
