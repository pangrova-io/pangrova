-- OPTIMIZE retains its operation identity while using the same compaction authority.
-- Preserve all original issuance, lease, catalog, Worker and phase fences.
CREATE OR REPLACE FUNCTION guard_compaction_worker_issuance() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.drained_at IS NOT NULL OR NOT EXISTS (
            SELECT 1 FROM table_control_maintenance_run r
            JOIN compaction_group_attempts g ON g.run_id=r.run_id
            WHERE (g.run_id,g.page_ordinal,g.group_ordinal)=(NEW.run_id,NEW.page_ordinal,NEW.group_ordinal)
                AND r.state='RUNNING' AND r.operation IN ('COMPACT','OPTIMIZE') AND g.settled_at IS NULL
                AND NEW.issuance_event_id=g.attempt_id AND NEW.task_id='compact-' || g.attempt_id::text)
            OR NOT EXISTS (
            SELECT 1 FROM task_state_journal t WHERE t.event_id=NEW.issuance_event_id
              AND (t.query_id,t.task_id,t.worker_id,t.coordinator_id,t.owner_incarnation,t.owner_fencing_token,
                   encode(sha256(t.admission_seal),'hex'),t.canonical_drain_identity->>'attemptSha256')
                = (NEW.run_id::text,NEW.task_id,NEW.worker_id,NEW.coordinator_id,NEW.coordinator_incarnation,
                   NEW.coordinator_fencing_token,NEW.seal_sha256::text,NEW.attempt_sha256::text)
              AND t.state='SCHEDULED' AND t.report_sequence=0
              AND t.canonical_drain_identity->>'remoteShuffle'='false'
              AND t.recovery_drain_receipt IS NULL) THEN
            RAISE EXCEPTION 'Compaction binding requires the exact original undrained task issuance';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP<>'UPDATE' OR OLD.drained_at IS NOT NULL
        OR ROW(OLD.run_id,OLD.page_ordinal,OLD.group_ordinal,OLD.issuance_event_id,OLD.task_id,OLD.worker_id,
               OLD.worker_admission_domain,OLD.worker_incarnation,OLD.coordinator_id,OLD.coordinator_incarnation,
               OLD.coordinator_fencing_token,OLD.seal_sha256,OLD.attempt_sha256,OLD.canonical_request,OLD.enrolled_at)
            IS DISTINCT FROM
           ROW(NEW.run_id,NEW.page_ordinal,NEW.group_ordinal,NEW.issuance_event_id,NEW.task_id,NEW.worker_id,
               NEW.worker_admission_domain,NEW.worker_incarnation,NEW.coordinator_id,NEW.coordinator_incarnation,
               NEW.coordinator_fencing_token,NEW.seal_sha256,NEW.attempt_sha256,NEW.canonical_request,NEW.enrolled_at)
        OR NEW.drained_at IS NULL THEN
        RAISE EXCEPTION 'Compaction physical issuance and first drain evidence are immutable';
    END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION require_live_paimon_compaction_stage(event UUID, owner_fingerprint VARCHAR)
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM paimon_compaction_admissions a
      JOIN paimon_catalog_owners o ON o.fingerprint=a.fingerprint AND o.compaction_fingerprint=a.fingerprint
      JOIN paimon_catalog_publications parent ON parent.fingerprint=a.parent_fingerprint
      JOIN paimon_catalog_heads h ON h.table_uuid=parent.table_uuid AND h.branch=parent.branch
      JOIN table_control_maintenance_run r ON r.run_id=a.run_id
      JOIN table_control_registry z ON z.table_id=r.table_id
      JOIN table_control_name_reservation n ON n.table_id=z.table_id
      JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
      JOIN compaction_group_worker_issuances i ON i.run_id=r.run_id
      JOIN compaction_group_attempts g ON (g.run_id,g.page_ordinal,g.group_ordinal)=(i.run_id,i.page_ordinal,i.group_ordinal)
      JOIN compaction_pages p ON (p.run_id,p.page_ordinal)=(i.run_id,i.page_ordinal)
      JOIN task_state_journal t ON t.event_id=i.issuance_event_id
      JOIN execution_anchor x ON x.execution_id=t.query_id
      JOIN worker_registry w ON w.worker_id=t.worker_id
      WHERE a.fingerprint=owner_fingerprint AND i.issuance_event_id=event
        AND g.attempt_id=event AND i.drained_at IS NULL AND g.settled_at IS NULL AND p.settled_at IS NULL
        AND h.reference_revision=parent.reference_revision AND h.snapshot_id=parent.snapshot_id
        AND z.catalog_name=h.catalog_name AND z.schema_name=h.schema_name AND z.table_name=h.table_name
        AND z.catalog_incarnation_id=h.catalog_incarnation AND z.catalog_revision=h.catalog_revision
        AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='PAIMON'
        AND z.format_table_uuid=h.table_uuid::text AND z.format_location=h.table_root
        AND n.catalog_name=h.catalog_name AND n.schema_name=h.schema_name AND n.table_name=h.table_name
        AND r.state='RUNNING' AND r.operation IN ('COMPACT','OPTIMIZE') AND r.version_before=a.version_before
        AND r.actor=a.actor AND r.details->>'maintenance_tenant'=h.tenant_id
        AND r.details->>'lease_holder'=a.lease_holder AND r.details->>'lease_epoch'=a.lease_epoch::text
        AND l.holder_id=a.lease_holder AND l.epoch=a.lease_epoch AND l.expires_at>clock_timestamp()
        AND t.state='SCHEDULED' AND t.report_sequence=0 AND t.recovery_drain_receipt IS NULL
        AND t.query_id=i.run_id::text AND t.task_id=i.task_id AND t.worker_id=i.worker_id
        AND t.coordinator_id=i.coordinator_id AND t.owner_incarnation=i.coordinator_incarnation
        AND t.owner_fencing_token=i.coordinator_fencing_token
        AND encode(sha256(t.admission_seal),'hex')=i.seal_sha256
        AND t.canonical_drain_identity->>'attemptSha256'=i.attempt_sha256
        AND x.owner_id=i.coordinator_id AND x.owner_incarnation=i.coordinator_incarnation
        AND x.fencing_token=i.coordinator_fencing_token AND x.expires_at>clock_timestamp()
        AND x.recovery_drain_state<>2
        AND w.host=t.worker_host AND w.http_port=t.worker_http_port
        AND w.admission_domain_id=i.worker_admission_domain AND w.incarnation_id=i.worker_incarnation
      FOR SHARE OF h,z,n,r,l,i,g,p,t,x,w;
    IF NOT FOUND OR NOT EXISTS (
        SELECT 1 FROM compaction_group_worker_issuances i
          JOIN execution_anchor x ON x.execution_id=i.run_id::text
          JOIN table_control_maintenance_run r ON r.run_id=i.run_id
          JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
        WHERE i.issuance_event_id=event AND x.expires_at>clock_timestamp() AND l.expires_at>clock_timestamp()
    ) THEN
        RAISE EXCEPTION 'Paimon physical stage requires its exact current original Worker and maintenance owner';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION require_live_paimon_compaction_preparation(owner_fingerprint VARCHAR) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM paimon_compaction_admissions a
      JOIN paimon_catalog_owners o ON o.fingerprint=a.fingerprint AND o.compaction_fingerprint=a.fingerprint
      JOIN paimon_catalog_publications parent ON parent.fingerprint=a.parent_fingerprint
      JOIN paimon_catalog_heads h ON h.table_uuid=parent.table_uuid AND h.branch=parent.branch
      JOIN table_control_maintenance_run r ON r.run_id=a.run_id
      JOIN table_control_registry t ON t.table_id=r.table_id
      JOIN table_control_name_reservation n ON n.table_id=t.table_id
      JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
      WHERE a.fingerprint=owner_fingerprint
        AND h.reference_revision=parent.reference_revision AND h.snapshot_id=parent.snapshot_id
        AND t.catalog_name=h.catalog_name AND t.schema_name=h.schema_name AND t.table_name=h.table_name
        AND t.catalog_incarnation_id=h.catalog_incarnation AND t.catalog_revision=h.catalog_revision
        AND t.state='ACTIVE' AND t.ownership_mode='MANAGED' AND t.format='PAIMON'
        AND t.format_table_uuid=h.table_uuid::text AND t.format_location=h.table_root
        AND n.catalog_name=h.catalog_name AND n.schema_name=h.schema_name AND n.table_name=h.table_name
        AND r.state='RUNNING' AND r.operation IN ('COMPACT','OPTIMIZE') AND r.version_before=a.version_before
        AND r.actor=a.actor AND r.details->>'maintenance_tenant'=h.tenant_id
        AND r.details->>'lease_holder'=a.lease_holder AND r.details->>'lease_epoch'=a.lease_epoch::text
        AND l.holder_id=a.lease_holder AND l.epoch=a.lease_epoch
      FOR SHARE OF h,r,t,n,l;
    IF NOT FOUND OR NOT EXISTS (
        SELECT 1 FROM paimon_compaction_admissions a JOIN table_control_maintenance_run r ON r.run_id=a.run_id
          JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
        WHERE a.fingerprint=owner_fingerprint AND l.expires_at>clock_timestamp()
    ) THEN
        RAISE EXCEPTION 'Paimon compact preparation requires its live original maintenance owner and head';
    END IF;
END $$;
