-- A preparation start can commit before the first metadata object is submitted.
-- Retire such an abandoned original only after all physical stages and the
-- original coordinator are drained, under the exact independent successor.
-- Never retry a started metadata PUT, publish, discard a receipt or reclaim an object.
CREATE FUNCTION confirm_abandoned_paimon_compaction_preparation(
    original_run UUID, successor_owner VARCHAR, successor_incarnation VARCHAR, successor_fence BIGINT,
    successor_holder VARCHAR, successor_epoch BIGINT) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE
    original table_control_maintenance_run%ROWTYPE;
    original_fingerprint VARCHAR(64);
    decision_at TIMESTAMPTZ;
BEGIN
    SELECT * INTO original FROM table_control_maintenance_run r
        WHERE r.run_id=original_run AND r.operation IN ('COMPACT','OPTIMIZE')
          AND r.details->>'compaction_execution'='WORKER'
          AND r.details->>'compaction_execution_fence' ~ '^[1-9][0-9]*$'
          AND ((r.state='RUNNING' AND NOT r.details ? 'compaction_recovery') OR
               (r.state='FAILED' AND r.details->>'compaction_recovery'='RETIRED_BEFORE_METADATA_SUBMISSION'))
        FOR UPDATE;
    IF NOT FOUND OR successor_fence<=(original.details->>'compaction_execution_fence')::numeric THEN
        RETURN FALSE;
    END IF;

    -- Match the original catalog admission, unchanged accepted parent and current successor.
    -- All original phase writes require this same run/head; lock the relevant rows until retirement.
    SELECT a.fingerprint INTO original_fingerprint FROM paimon_compaction_admissions a
      JOIN paimon_catalog_owners o ON o.fingerprint=a.fingerprint AND o.compaction_fingerprint=a.fingerprint
      JOIN paimon_catalog_publications parent ON parent.fingerprint=a.parent_fingerprint
      JOIN paimon_compaction_preparation_starts s ON s.fingerprint=a.fingerprint
      JOIN paimon_catalog_heads h ON h.table_uuid=parent.table_uuid AND h.branch=parent.branch
      JOIN table_control_registry t ON t.table_id=original.table_id
      JOIN table_control_name_reservation n ON n.table_id=t.table_id
      JOIN catalog_definitions d ON d.name=h.catalog_name
      JOIN distributed_lease l ON l.lease_key='table-maintenance:'||t.table_id::text
      JOIN execution_anchor x ON x.execution_id=a.run_id::text
      WHERE a.run_id=original_run
        AND (h.reference_revision,h.snapshot_id,h.accepted_revision)=
            (parent.reference_revision,parent.snapshot_id,parent.reference_revision)
        AND (t.catalog_name,t.schema_name,t.table_name)=(h.catalog_name,h.schema_name,h.table_name)
        AND (t.catalog_incarnation_id,t.catalog_revision)=(h.catalog_incarnation,h.catalog_revision)
        AND t.state='ACTIVE' AND t.ownership_mode='MANAGED' AND t.format='PAIMON'
        AND t.format_table_uuid=h.table_uuid::text AND t.format_location=h.table_root
        AND (n.catalog_name,n.schema_name,n.table_name)=(h.catalog_name,h.schema_name,h.table_name)
        AND d.state='ACTIVE' AND d.deployment_use='SERVING'
        AND (d.incarnation_id,d.revision)=(h.catalog_incarnation,h.catalog_revision)
        AND (d.allowed_tenants IS NULL OR d.allowed_tenants='[]'::jsonb OR d.allowed_tenants ? h.tenant_id)
        AND original.actor=a.actor AND original.version_before=a.version_before
        AND original.details->>'maintenance_tenant'=h.tenant_id
        AND original.details->>'lease_holder'=a.lease_holder AND original.details->>'lease_epoch'=a.lease_epoch::text
        AND (l.holder_id,l.epoch)=(successor_holder,successor_epoch)
        AND successor_holder<>a.lease_holder AND successor_epoch>a.lease_epoch
        AND l.expires_at>clock_timestamp()
        AND (x.owner_id,x.owner_incarnation,x.fencing_token)
            =(successor_owner,successor_incarnation,successor_fence)
        AND x.recovery_drain_state IN (1,2) AND x.expires_at>clock_timestamp()
        AND (x.coordinator_work_token IS NULL OR x.coordinator_work_exited)
        AND paimon_compaction_physical_completion(a)
      FOR SHARE OF h,t,n,d,l,s FOR UPDATE OF x;
    IF NOT FOUND THEN RETURN FALSE; END IF;

    -- A RESERVED slot has no provider receipt and has never crossed the
    -- irreversible STARTED transition. Any submitted or uncertain write
    -- retains the original for a separate recovery decision.
    IF EXISTS(SELECT 1 FROM paimon_catalog_preparations WHERE fingerprint=original_fingerprint)
       OR EXISTS(SELECT 1 FROM paimon_catalog_membership_seals WHERE fingerprint=original_fingerprint)
       OR EXISTS(SELECT 1 FROM paimon_catalog_publications WHERE fingerprint=original_fingerprint)
       OR EXISTS(SELECT 1 FROM paimon_reserved_append_objects o WHERE o.fingerprint=original_fingerprint AND (
               (o.compaction_preparation AND (o.state<>'RESERVED' OR o.object_version IS NOT NULL))
               OR (NOT o.compaction_preparation AND
                   (o.state<>'VERIFIED' OR o.object_version IS NULL OR NOT EXISTS(
                       SELECT 1 FROM paimon_compaction_stage_executions s
                       WHERE s.issuance_event=o.compaction_issuance_event
                         AND s.fingerprint=o.fingerprint AND s.sealed_at IS NOT NULL)))))
       OR EXISTS(SELECT 1 FROM paimon_compaction_stage_executions s
           WHERE s.fingerprint=original_fingerprint AND (s.sealed_at IS NULL OR
               s.output_object_count IS DISTINCT FROM
               (SELECT count(*) FROM paimon_reserved_append_objects o
                WHERE o.fingerprint=original_fingerprint AND o.compaction_issuance_event=s.issuance_event))) THEN
        RETURN FALSE;
    END IF;

    -- Preserve any other execution owner or unrelated retained evidence. Use
    -- the exact physical group settlement/drain relation, as in V285 retirement.
    IF EXISTS(SELECT 1 FROM query_state_journal WHERE query_id=original_run::text)
       OR EXISTS(SELECT 1 FROM write_commit_journal WHERE query_id=original_run::text)
       OR EXISTS(SELECT 1 FROM write_commit_receipts WHERE query_id=original_run::text)
       OR EXISTS(SELECT 1 FROM managed_source_task_read_roots WHERE execution_id=original_run::text)
       OR EXISTS(SELECT 1 FROM query_evidence_retention WHERE execution_id=original_run::text)
       OR EXISTS(SELECT 1 FROM materialization.reader_pins
                     WHERE reader_kind='QUERY' AND reader_id=original_run::text)
       OR EXISTS(SELECT 1 FROM task_state_journal j WHERE j.query_id=original_run::text
           AND NOT EXISTS(
               SELECT 1 FROM compaction_group_worker_issuances i
               JOIN compaction_group_attempts g USING(run_id,page_ordinal,group_ordinal)
               WHERE i.run_id=original_run AND i.task_id=j.task_id AND i.worker_id=j.worker_id
                 AND i.coordinator_id=j.coordinator_id AND i.coordinator_incarnation=j.owner_incarnation
                 AND i.coordinator_fencing_token=j.owner_fencing_token
                 AND i.coordinator_fencing_token<successor_fence
                 AND i.drained_at IS NOT NULL AND g.settled_at IS NOT NULL
                 AND (j.admission_seal IS NULL OR j.event_id=i.issuance_event_id))) THEN
        RETURN FALSE;
    END IF;
    IF to_regclass('shuffle.shuffle_query_scope') IS NOT NULL THEN
        IF EXISTS(SELECT 1 FROM shuffle.shuffle_query_scope WHERE query_id=original_run::text) THEN
            RETURN FALSE;
        END IF;
    END IF;
    IF to_regclass('shuffle.shuffle_cleanup_intent') IS NOT NULL THEN
        IF EXISTS(SELECT 1 FROM shuffle.shuffle_cleanup_intent WHERE query_id=original_run::text) THEN
            RETURN FALSE;
        END IF;
    END IF;

    decision_at:=clock_timestamp();
    IF decision_at<original.started_at OR NOT EXISTS(
        SELECT 1 FROM distributed_lease WHERE lease_key='table-maintenance:'||original.table_id::text
          AND (holder_id,epoch)=(successor_holder,successor_epoch) AND expires_at>decision_at) THEN
        RETURN FALSE;
    END IF;
    UPDATE execution_anchor SET recovery_drain_state=2
        WHERE execution_id=original_run::text
          AND (owner_id,owner_incarnation,fencing_token)=(successor_owner,successor_incarnation,successor_fence)
          AND recovery_drain_state IN (1,2) AND expires_at>decision_at;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    IF original.state='RUNNING' THEN
        UPDATE table_control_maintenance_run SET state='FAILED',version_after='',
            details=details||jsonb_build_object('compaction_recovery','RETIRED_BEFORE_METADATA_SUBMISSION'),
            finished_at=decision_at WHERE run_id=original_run AND state='RUNNING';
        IF NOT FOUND THEN RAISE EXCEPTION 'Original Paimon preparation changed during retirement'; END IF;
    END IF;
    RETURN TRUE;
END $$;
