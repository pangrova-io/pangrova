-- Admission still checks the live task output with iceberg_original_compaction_data_uuid.
-- The publication member and terminal are immutable. Once those are committed, recovery
-- can purge the task journal without destroying the identity of an accepted data file.
-- Resolve only the original producing publication, also when a later APPEND inherits it.
CREATE OR REPLACE FUNCTION iceberg_accepted_compaction_data_uuid(data_slot UUID)
RETURNS UUID LANGUAGE sql STABLE AS $$
    SELECT b.format_table_uuid
    FROM iceberg_compaction_admissions a
    JOIN iceberg_catalog_publications parent ON parent.fingerprint=a.parent_fingerprint
    JOIN write_commit_reserved_objects b ON b.reservation=parent.metadata_slot
    JOIN table_control_maintenance_run r ON r.run_id=a.run_id
    JOIN compaction_group_attempts g ON g.run_id=a.run_id
    JOIN compaction_pages p ON p.run_id=g.run_id AND p.page_ordinal=g.page_ordinal
    JOIN compaction_group_worker_issuances i ON i.run_id=g.run_id
       AND i.page_ordinal=g.page_ordinal AND i.group_ordinal=g.group_ordinal
    JOIN iceberg_object_owners o ON o.maintenance_issuance_event=i.issuance_event_id
        AND o.fingerprint=i.attempt_sha256
    JOIN write_commit_reserved_objects s ON s.fingerprint=o.fingerprint
    JOIN iceberg_catalog_publications accepted ON accepted.fingerprint=a.fingerprint
    JOIN iceberg_catalog_publication_members m ON m.fingerprint=a.fingerprint AND m.reservation=s.reservation
    JOIN write_commit_reserved_objects n ON n.reservation=accepted.metadata_slot
    WHERE s.reservation=$1 AND iceberg_compaction_terminal_matches(accepted,r)
      AND accepted.base_slot=b.reservation AND n.format_table_uuid=b.format_table_uuid
      AND n.control_table_id=b.control_table_id AND n.table_root=b.table_root
      AND n.tenant_id=b.tenant_id AND n.storage_scope=b.storage_scope
      AND b.state='VERIFIED' AND s.state='VERIFIED' AND s.format_table_uuid IS NULL
      AND s.base_snapshot IS NULL AND s.issued_event IS NULL
      AND s.execution_id=a.run_id::text AND s.control_table_id=b.control_table_id
      AND s.tenant_id=b.tenant_id AND s.catalog_name=b.catalog_name
      AND s.catalog_incarnation=b.catalog_incarnation AND s.catalog_revision=b.catalog_revision
      AND s.schema_name=b.schema_name AND s.table_name=b.table_name
      AND s.provider=b.provider AND s.storage_scope=b.storage_scope AND s.table_root=b.table_root
      AND o.maintenance_scope_sha256=b.storage_scope
      AND r.table_id=b.control_table_id AND r.actor=a.actor AND r.version_before=a.version_before
      AND r.details->>'maintenance_tenant'=b.tenant_id
      AND g.worker_holder=a.lease_holder AND g.worker_epoch=a.lease_epoch AND g.attempt_id=i.issuance_event_id
      AND g.settled_at IS NOT NULL AND p.settled_at IS NOT NULL AND i.drained_at IS NOT NULL
      AND p.page_content#>>'{cursor,plan,table,format}'='ICEBERG'
      AND p.page_content#>>'{cursor,plan,table,formatTableUuid}'=b.format_table_uuid::text
      AND p.page_content#>>'{cursor,plan,table,location}'=b.table_root
      AND p.page_content#>>'{cursor,plan,source,token}'=a.version_before
      AND left(s.uri,length(s.table_root||'/data/compact-'||g.attempt_id::text||'-'))
          =s.table_root||'/data/compact-'||g.attempt_id::text||'-'
      AND EXISTS (
          SELECT 1 FROM write_commit_reserved_objects descriptor
          WHERE descriptor.fingerprint=o.fingerprint AND descriptor.state='VERIFIED'
            AND descriptor.uri=b.table_root||'/_pangrova/maintenance/'||g.attempt_id::text||'.iceberg'
            AND descriptor.uri=(g.receipt_reference::jsonb)->>'uri'
            AND descriptor.object_version=(g.receipt_reference::jsonb)->>'version'
            AND encode(descriptor.sha256,'hex')=(g.receipt_reference::jsonb)->>'sha256')
$$;
