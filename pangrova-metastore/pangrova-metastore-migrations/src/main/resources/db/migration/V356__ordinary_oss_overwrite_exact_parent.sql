-- Reuse the original terminal DATA/TRANSACTION owner for a positive-version
-- OSS replacement. The exact original accepted parent remains mandatory,
-- but no parent files are inherited. No changes to S3 or initial OSS CREATE.
CREATE OR REPLACE FUNCTION require_current_ordinary_final_owner(owner_fingerprint TEXT)
RETURNS managed_source_publications LANGUAGE plpgsql AS $$
DECLARE original managed_source_publications%ROWTYPE;
BEGIN
    SELECT p.* INTO original FROM managed_source_publications p
      JOIN managed_source_exact_closure_intents ci ON ci.fingerprint=p.fingerprint
      JOIN write_commit_journal w ON w.query_id=p.execution_id AND w.commit_fingerprint=p.fingerprint
      JOIN execution_anchor x ON x.execution_id=p.execution_id
      JOIN managed_source_heads h ON h.catalog_name=p.catalog_name AND h.catalog_incarnation=p.catalog_incarnation
          AND h.tenant_id=p.tenant_id AND h.schema_name=p.schema_name AND h.table_name=p.table_name
      JOIN table_control_registry z ON z.catalog_name=p.catalog_name AND z.catalog_incarnation_id=p.catalog_incarnation
          AND z.catalog_revision=p.catalog_revision AND z.schema_name=p.schema_name AND z.table_name=p.table_name
      JOIN table_control_name_reservation n ON n.table_id=z.table_id
      JOIN catalog_definitions d ON d.name=p.catalog_name AND d.incarnation_id=p.catalog_incarnation
          AND d.revision=p.catalog_revision
      WHERE p.fingerprint=owner_fingerprint AND p.state IN ('PREPARING','PREPARED')
        AND p.published_version=p.base_version+1
        AND ((p.base_version=0 AND ci.base_membership IS NULL AND p.inherited_membership IS NULL)
            OR (p.base_version>0 AND EXISTS (
                SELECT 1 FROM managed_source_publications b
                JOIN managed_source_exact_closure_seals bs ON bs.fingerprint=b.fingerprint
                WHERE b.fingerprint=ci.base_membership AND b.state='ACCEPTED'
                  AND b.published_version=p.base_version AND b.published_version=b.base_version+1
                  AND b.catalog_name=p.catalog_name AND b.catalog_incarnation=p.catalog_incarnation
                  AND b.catalog_revision=p.catalog_revision AND b.tenant_id=p.tenant_id
                  AND b.table_id=p.table_id AND b.dataset_uri=p.dataset_uri AND b.generation=p.generation
                  AND (EXISTS (SELECT 1 FROM iceberg_object_owners bo
                      WHERE bo.ordinary_publication_fingerprint=b.fingerprint AND bo.fingerprint=b.fingerprint)
                      OR ordinary_append_mutation_parent(b))
                  AND b.schema_sha256=p.schema_sha256 AND b.exact_receipt_protocol=3
                  AND b.exact_revision_scope_sha256=p.exact_revision_scope_sha256
            )))
        AND (p.dataset_uri LIKE 'oss://%' OR p.dataset_uri LIKE 's3://%') AND p.exact_receipt_protocol=3
        AND p.manifest_relative_path='_pangrova/prepared/'||p.fingerprint||'.manifest'
        AND ci.scope_sha256=p.exact_revision_scope_sha256
        AND ((w.write_mode='INSERT' AND ci.base_membership IS NOT DISTINCT FROM p.inherited_membership)
            OR (w.write_mode='OVERWRITE' AND p.inherited_membership IS NULL
                AND (p.dataset_uri LIKE 's3://%'
                    OR (p.dataset_uri LIKE 'oss://%' AND p.base_version>0 AND ci.base_membership IS NOT NULL))))
        AND h.table_id=p.table_id AND h.dataset_uri=p.dataset_uri AND h.generation=p.generation
        AND h.revision=p.base_revision AND h.visible_version=p.base_version AND h.schema_sha256=p.schema_sha256
        AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='LANCE'
        AND z.format_table_uuid=p.table_id AND z.format_location=p.dataset_uri
        AND n.catalog_name=z.catalog_name AND n.schema_name=z.schema_name AND n.table_name=z.table_name
        AND d.state='ACTIVE' AND d.provider='lance'
        AND w.tenant_id=p.tenant_id AND w.catalog_name=p.catalog_name AND w.table_name=p.schema_name||'.'||p.table_name
        AND w.base_snapshot_id=p.base_version AND w.state='PENDING' AND w.publication_started
        AND w.published_version IS NULL AND w.owner_id=p.intent_owner_id
        AND w.owner_incarnation=p.intent_owner_incarnation AND w.execution_fencing_token=p.intent_owner_token
        AND x.expires_at>clock_timestamp() AND x.recovery_drain_state<>2
        AND (x.fencing_token>w.execution_fencing_token OR
            (x.fencing_token=w.execution_fencing_token AND x.owner_id=w.owner_id
                AND x.owner_incarnation=w.owner_incarnation))
        AND EXISTS (
            SELECT 1 FROM iceberg_object_owners o
            JOIN physical_write_issuance_inventory i ON i.event_id=o.worker_write_issuance_event
            JOIN write_commit_reserved_objects txn ON txn.fingerprint=o.fingerprint
                AND txn.ordinary_slot_role IN ('TRANSACTION','EMPTY_TRANSACTION') AND txn.state='VERIFIED'
            LEFT JOIN write_commit_reserved_objects data ON data.fingerprint=o.fingerprint
                AND data.ordinary_slot_role='DATA'
            WHERE i.query_id=p.execution_id
                AND (p.dataset_uri LIKE 'oss://%' OR (i.physical_write_allocation ? 'ordinaryTransaction'
                    AND ordinary_transaction_extent_valid(i.physical_write_allocation)))
                AND txn.provider=upper(split_part(p.dataset_uri,'://',1))
                AND (i.physical_write_allocation->>'baseSnapshotId')=p.base_version::text
                AND o.worker_write_scope_sha256=p.exact_revision_scope_sha256
                AND txn.control_table_id=z.table_id AND txn.storage_scope=p.exact_revision_scope_sha256
                AND ((txn.ordinary_slot_role='TRANSACTION' AND data.state='VERIFIED'
                      AND data.control_table_id=z.table_id AND data.storage_scope=txn.storage_scope
                      AND data.provider=txn.provider
                      AND NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects bad
                          WHERE bad.fingerprint=o.fingerprint AND bad.ordinary_slot_role='DATA'
                            AND (bad.state<>'VERIFIED' OR bad.control_table_id<>z.table_id
                              OR bad.storage_scope<>txn.storage_scope OR bad.provider<>txn.provider)))
                     OR (txn.ordinary_slot_role='EMPTY_TRANSACTION' AND data.fingerprint IS NULL))
                AND (i.retired OR EXISTS (
                    SELECT 1 FROM task_state_journal t WHERE t.query_id=i.query_id AND t.task_id=i.task_id
                        AND t.worker_id=i.worker_id AND t.coordinator_id=i.coordinator_id
                        AND t.owner_incarnation=i.owner_incarnation AND t.owner_fencing_token=i.owner_fencing_token
                        AND t.state='FINISHED' AND t.report_sequence>0)))
        FOR SHARE OF p,ci,w,x,h,z,n,d;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Final ordinary metadata requires its original pending publication and terminal slots';
    END IF;
    RETURN original;
END $$;
