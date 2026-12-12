-- A qualified original Iceberg Worker plan may finish with exactly one empty
-- settled page. No object allocation or successor publication is created.
-- Reuse the original V244 admission, V247/V300 page and original maintenance run.
CREATE FUNCTION iceberg_compaction_no_rewrite_matches(a iceberg_compaction_admissions,
    terminal table_control_maintenance_run) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT 1 FROM iceberg_object_owners o
        JOIN iceberg_catalog_publications parent ON parent.fingerprint=(a).parent_fingerprint
        JOIN write_commit_reserved_objects metadata ON metadata.reservation=parent.metadata_slot
            AND metadata.fingerprint=parent.fingerprint
        JOIN compaction_pages p ON p.run_id=(a).run_id AND p.page_ordinal=0
        WHERE o.fingerprint=(a).fingerprint AND o.compaction_fingerprint=(a).fingerprint
          AND metadata.state='VERIFIED'
          AND (terminal).run_id=(a).run_id AND (terminal).table_id=metadata.control_table_id
          AND (terminal).state='SKIPPED' AND (terminal).operation='COMPACT'
          AND (terminal).actor=(a).actor AND (terminal).version_before=(a).version_before
          AND (terminal).version_after=(a).version_before
          AND (terminal).finished_at IS NOT NULL AND (terminal).finished_at>=(terminal).started_at
          AND (terminal).details->>'reason'='NO_ELIGIBLE_COMPACTION'
          AND (terminal).details->>'compaction_execution'='WORKER'
          AND (terminal).details->>'maintenance_tenant'=metadata.tenant_id
          AND (terminal).details->>'lease_holder'=(a).lease_holder
          AND (terminal).details->>'lease_epoch'=(a).lease_epoch::text
          AND (terminal).details->>'iceberg_no_rewrite'=(a).fingerprint
          AND (terminal).details->>'iceberg_no_rewrite_plan'=p.plan_fingerprint
          AND p.group_count=0 AND p.settled_at IS NOT NULL AND p.cursor_token='<start>'
          AND (a).admitted_at<=p.issued_at AND p.issued_at<=p.settled_at
          AND p.settled_at<=(terminal).finished_at
          AND p.page_content->'groups'='[]'::jsonb AND p.page_content->'next'='null'::jsonb
          AND p.page_content#>'{cursor,token}'='null'::jsonb
          AND p.page_content#>>'{cursor,ordinal}'='0'
          AND p.page_content#>>'{cursor,plan,fingerprint}'=p.plan_fingerprint
          AND p.page_content#>>'{cursor,plan,run,runId}'=(a).run_id::text
          AND p.page_content#>>'{cursor,plan,run,tableId}'=(terminal).table_id::text
          AND p.page_content#>>'{cursor,plan,run,holder}'=(a).lease_holder
          AND p.page_content#>>'{cursor,plan,run,epoch}'=(a).lease_epoch::text
          AND p.page_content#>>'{cursor,plan,run,versionBefore}'=(a).version_before
          AND p.page_content#>>'{cursor,plan,table,format}'='ICEBERG'
          AND p.page_content#>>'{cursor,plan,table,formatTableUuid}'=metadata.format_table_uuid::text
          AND p.page_content#>>'{cursor,plan,table,location}'=metadata.table_root
          AND p.page_content#>>'{cursor,plan,source,format}'='ICEBERG'
          AND p.page_content#>>'{cursor,plan,source,token}'=(a).version_before
          AND p.page_content#>>'{cursor,plan,budget,maxGroupsPerPage}'=(terminal).details->>'compaction_groups'
          AND p.page_content#>>'{cursor,plan,budget,maxReferenceBytesPerPage}'=(terminal).details->>'compaction_references'
          AND p.page_content#>>'{cursor,plan,budget,maxInputFilesPerGroup}'=(terminal).details->>'compaction_input_files'
          AND p.page_content#>>'{cursor,plan,budget,maxInputBytesPerGroup}'=(terminal).details->>'compaction_input_bytes'
          AND p.page_content#>>'{cursor,plan,budget,maxWorkingSetBytesPerGroup}'=(terminal).details->>'compaction_working_bytes'
          AND p.page_content#>>'{cursor,plan,budget,maxOutputFilesPerGroup}'=(terminal).details->>'compaction_output_files'
          AND p.page_content#>>'{cursor,plan,budget,maxOutputBytesPerGroup}'=(terminal).details->>'compaction_output_bytes'
          AND NOT EXISTS(SELECT 1 FROM compaction_pages extra
              WHERE extra.run_id=(a).run_id AND extra.page_ordinal<>0)
          AND NOT EXISTS(SELECT 1 FROM compaction_prepared_plan_pages extra WHERE extra.run_id=(a).run_id)
          AND NOT EXISTS(SELECT 1 FROM compaction_group_attempts g WHERE g.run_id=(a).run_id)
          AND NOT EXISTS(SELECT 1 FROM compaction_group_worker_issuances i WHERE i.run_id=(a).run_id)
          AND NOT EXISTS(SELECT 1 FROM write_commit_reserved_objects s
              WHERE s.fingerprint=(a).fingerprint OR s.execution_id=(a).run_id::text)
          AND NOT EXISTS(SELECT 1 FROM iceberg_catalog_publications s WHERE s.fingerprint=(a).fingerprint))
$$;

CREATE FUNCTION guard_iceberg_compaction_no_rewrite() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE admission iceberg_compaction_admissions%ROWTYPE;
        original RECORD;
        pointer TEXT;
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.details ? 'iceberg_no_rewrite' THEN
            RAISE EXCEPTION 'Iceberg no-rewrite cannot be inserted as an already finished run';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.details ? 'iceberg_no_rewrite' THEN
        RAISE EXCEPTION 'Iceberg original no-rewrite terminal receipt is immutable';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    IF NOT (NEW.details ? 'iceberg_no_rewrite') THEN RETURN NEW; END IF;
    SELECT a.* INTO admission FROM iceberg_compaction_admissions a WHERE a.run_id=NEW.run_id;
    IF NOT FOUND OR OLD.state<>'RUNNING'
        OR ROW(OLD.run_id,OLD.table_id,OLD.operation,OLD.mode,OLD.version_before,OLD.actor,OLD.started_at)
            IS DISTINCT FROM ROW(NEW.run_id,NEW.table_id,NEW.operation,NEW.mode,NEW.version_before,NEW.actor,NEW.started_at)
        OR NOT (OLD.details <@ NEW.details) OR NOT iceberg_compaction_no_rewrite_matches(admission,NEW) THEN
        RAISE EXCEPTION 'Iceberg no-rewrite requires the exact settled empty original plan';
    END IF;
    SELECT parent.catalog_schema,b.uri,b.catalog_name,b.schema_name,b.table_name,
           l.expires_at AS lease_expiry,x.expires_at AS owner_expiry,NEW.details->>'compaction_deadline_ms' AS deadline
      INTO original
      FROM iceberg_catalog_publications parent
      JOIN write_commit_reserved_objects b ON b.reservation=parent.metadata_slot AND b.fingerprint=parent.fingerprint
      JOIN table_control_registry t ON t.table_id=NEW.table_id AND t.table_id=b.control_table_id
      JOIN table_control_name_reservation n ON n.table_id=t.table_id
      JOIN catalog_definitions d ON d.name=t.catalog_name
      JOIN distributed_lease l ON l.lease_key='table-maintenance:'||NEW.table_id::text
      JOIN execution_anchor x ON x.execution_id=NEW.run_id::text
      WHERE parent.fingerprint=admission.parent_fingerprint AND b.state='VERIFIED'
        AND t.state='ACTIVE' AND t.ownership_mode='MANAGED' AND t.format='ICEBERG'
        AND t.format_table_uuid=b.format_table_uuid::text AND t.format_location=b.table_root
        AND t.catalog_incarnation_id=b.catalog_incarnation AND t.catalog_revision=b.catalog_revision
        AND t.version_token=admission.version_before
        AND (t.catalog_name,t.schema_name,t.table_name)=(b.catalog_name,b.schema_name,b.table_name)
        AND (n.catalog_name,n.schema_name,n.table_name)=(b.catalog_name,b.schema_name,b.table_name)
        AND d.state='ACTIVE' AND d.provider='iceberg' AND d.incarnation_id=t.catalog_incarnation_id
        AND d.revision=t.catalog_revision
        AND l.holder_id=admission.lease_holder AND l.epoch=admission.lease_epoch
        AND x.owner_id=NEW.details->>'compaction_owner_id'
        AND x.owner_incarnation=NEW.details->>'compaction_owner_incarnation'
        AND x.fencing_token::text=NEW.details->>'compaction_execution_fence' AND x.recovery_drain_state<>2
      FOR SHARE OF t,n,d,l,x;
    IF NOT FOUND OR original.lease_expiry<=clock_timestamp() OR original.owner_expiry<=clock_timestamp()
        OR original.deadline IS NULL OR to_timestamp(original.deadline::bigint/1000.0)<=clock_timestamp() THEN
        RAISE EXCEPTION 'Iceberg no-rewrite requires its current original head and lease';
    END IF;
    EXECUTE format('SELECT metadata_location FROM %I.iceberg_tables WHERE catalog_name=$1 '
                   'AND table_namespace=$2 AND table_name=$3 '
                   'AND (iceberg_type=''TABLE'' OR iceberg_type IS NULL) FOR SHARE', original.catalog_schema)
      INTO STRICT pointer USING original.catalog_name,original.schema_name,original.table_name;
    IF pointer IS DISTINCT FROM original.uri THEN
        RAISE EXCEPTION 'Iceberg no-rewrite requires its original accepted catalog pointer';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER iceberg_compaction_no_rewrite_terminal BEFORE INSERT OR UPDATE OR DELETE
    ON table_control_maintenance_run FOR EACH ROW EXECUTE FUNCTION guard_iceberg_compaction_no_rewrite();

-- The same run-row lock orders terminal completion and insertion into its
-- existing immutable page/attempt inventory. No later physical work is admitted.
CREATE FUNCTION guard_iceberg_compaction_no_rewrite_inventory() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE no_rewrite BOOLEAN;
BEGIN
    SELECT r.details ? 'iceberg_no_rewrite' INTO no_rewrite
        FROM table_control_maintenance_run r WHERE r.run_id=NEW.run_id FOR SHARE OF r;
    IF no_rewrite THEN
        RAISE EXCEPTION 'Iceberg no-rewrite terminal inventory is immutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER iceberg_compaction_no_rewrite_pages BEFORE INSERT ON compaction_pages
    FOR EACH ROW EXECUTE FUNCTION guard_iceberg_compaction_no_rewrite_inventory();
CREATE TRIGGER iceberg_compaction_no_rewrite_groups BEFORE INSERT ON compaction_group_attempts
    FOR EACH ROW EXECUTE FUNCTION guard_iceberg_compaction_no_rewrite_inventory();
