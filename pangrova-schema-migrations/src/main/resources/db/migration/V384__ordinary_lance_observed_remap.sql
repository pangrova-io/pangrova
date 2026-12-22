-- A single SDK remap preserves the original index build version. Require the
-- complete, directly observed CREATE and the accepted rewrite of that parent.
-- The immutable exact closure, never a caller-supplied name, supplies all paths.
CREATE FUNCTION ordinary_remapped_btree_parent(parent managed_source_publications)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT (parent).state='ACCEPTED' AND (parent).dataset_uri LIKE 's3://%'
        AND (parent).exact_receipt_protocol=3 AND (parent).published_version=(parent).base_version+1
        AND EXISTS (
            SELECT 1 FROM managed_source_publications b
            JOIN managed_source_mutation_intents i ON i.execution_id=b.execution_id
                AND i.operation='CREATE_SCALAR_INDEX' AND i.tenant_id=b.tenant_id
                AND i.schema_name=b.schema_name AND i.table_name=b.table_name
                AND i.table_id=b.table_id AND i.target_version=b.published_version
            JOIN managed_source_exact_closure_intents ci ON ci.base_membership=b.fingerprint
                AND ci.fingerprint=(parent).fingerprint AND ci.scope_sha256=b.exact_revision_scope_sha256
            JOIN managed_source_exact_closure_seals s ON s.fingerprint=ci.fingerprint
                AND s.manifest_relative_path=(parent).manifest_relative_path
            JOIN managed_source_prepare_invocations a ON a.fingerprint=s.fingerprint
                AND a.invocation_id=s.invocation_id AND a.execution_id=(parent).execution_id
                AND a.state='DRAINED' AND a.page_index=2 AND a.response_sha256=s.response_sha256
                AND a.after_path='_pangrova/maintenance/finalization/observer'
            JOIN managed_source_prepare_invocations t ON t.fingerprint=a.fingerprint AND t.execution_id=a.execution_id
                AND t.state='DRAINED' AND t.page_index=1 AND t.invocation_id<>a.invocation_id
                AND t.after_path='_pangrova/maintenance/finalization/producer'
            JOIN iceberg_object_owners o ON o.fingerprint=s.fingerprint
                AND o.maintenance_publication_fingerprint=o.fingerprint AND o.maintenance_scope_sha256=ci.scope_sha256
            JOIN table_control_maintenance_run r ON r.run_id::text=a.execution_id AND r.operation='COMPACT'
                AND r.state='SUCCEEDED' AND r.details->>'maintenance_tenant'=b.tenant_id
                AND r.details->>'lance_compaction_membership'=s.fingerprint
                AND r.details->>'lance_compaction_observer_invocation'=a.invocation_id
                AND r.details->>'lance_compaction_index_segment'=o.lance_maintenance_index_roster->>'successor'
                AND r.details->>'lance_compaction_index_field'=i.field_id::text
                AND o.lance_maintenance_index_roster->>'fieldId'=i.field_id::text
            JOIN write_commit_reserved_objects f ON f.fingerprint=s.fingerprint AND f.control_table_id=r.table_id
                AND f.uri=(parent).dataset_uri||'/'||s.manifest_relative_path AND f.state='VERIFIED'
                AND f.provider='S3' AND f.storage_scope=ci.scope_sha256
                AND f.bytes=(parent).manifest_size AND f.sha256=(parent).manifest_sha256
            JOIN managed_source_exact_closure_receipts m ON m.fingerprint=s.fingerprint
                AND m.relative_path=s.manifest_relative_path AND m.provider=f.provider AND m.scope_sha256=f.storage_scope
                AND m.object_key=f.object_key AND m.version_id=f.object_version
                AND m.size_bytes=f.bytes AND m.content_sha256=encode(f.sha256,'hex')
            JOIN write_commit_reserved_objects txn ON txn.fingerprint=s.fingerprint AND txn.control_table_id=r.table_id
                AND txn.state='VERIFIED' AND txn.provider='S3' AND txn.storage_scope=ci.scope_sha256
                AND txn.uri=b.dataset_uri||'/_transactions/'||b.published_version::text||'-'||a.execution_id||'.txn'
            WHERE b.fingerprint=(parent).inherited_membership AND ordinary_direct_btree_parent(b)
                AND b.published_version=(parent).base_version AND b.row_count=(parent).row_count
                AND b.table_id=(parent).table_id AND b.tenant_id=(parent).tenant_id AND b.generation=(parent).generation
                AND b.catalog_name=(parent).catalog_name AND b.catalog_incarnation=(parent).catalog_incarnation
                AND b.catalog_revision=(parent).catalog_revision AND b.dataset_uri=(parent).dataset_uri
                AND b.schema_name=(parent).schema_name AND b.table_name=(parent).table_name
                AND b.schema_sha256=(parent).schema_sha256 AND b.exact_revision_scope_sha256=(parent).exact_revision_scope_sha256
                AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members old
                    WHERE old.fingerprint=b.fingerprint AND starts_with(old.relative_path,
                        '_indices/'||(o.lance_maintenance_index_roster->>'successor')||'/'))
                AND lance_maintenance_btree_source_matches(s.fingerprint,
                    o.lance_maintenance_index_roster->>'successor',r.details->>'lance_compaction_index_members_sha256','')
                AND (SELECT count(*) FROM managed_source_exact_closure_members x
                    WHERE x.fingerprint=s.fingerprint AND x.relative_path NOT LIKE 'data/%.lance')
                    =jsonb_array_length(o.lance_maintenance_index_roster->'members')
                AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements(o.lance_maintenance_index_roster->'members') entry
                    WHERE NOT EXISTS (
                        SELECT 1 FROM managed_source_exact_closure_members x
                        JOIN managed_source_exact_closure_receipts e
                            ON e.fingerprint=x.receipt_fingerprint AND e.relative_path=x.relative_path
                        JOIN write_commit_reserved_objects w ON w.fingerprint=e.fingerprint
                            AND w.uri=b.dataset_uri||'/'||e.relative_path AND w.control_table_id=r.table_id
                        WHERE x.fingerprint=s.fingerprint AND x.receipt_fingerprint=s.fingerprint
                            AND starts_with(x.relative_path,'_indices/'||(o.lance_maintenance_index_roster->>'successor')||'/')
                            AND w.state='VERIFIED' AND e.provider='S3' AND e.scope_sha256=ci.scope_sha256
                            AND w.storage_scope=e.scope_sha256 AND w.provider=e.provider
                            AND w.object_key=e.object_key AND w.object_version=e.version_id
                            AND w.bytes=e.size_bytes AND encode(w.sha256,'hex')=e.content_sha256
                            AND entry=jsonb_build_object('uri',w.uri,'bytes',e.size_bytes,'sha256',e.content_sha256)))
        )
$$;

-- Keep the original V376 fences. Only UPDATE and MERGE can retire the remapped parent.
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
                      OR ordinary_append_mutation_parent(b)
                      OR (w.write_mode IN ('UPDATE','MERGE') AND (ordinary_direct_btree_parent(b)
                            OR (p.inherited_membership=b.fingerprint AND ordinary_remapped_btree_parent(b)))))
                  AND b.schema_sha256=p.schema_sha256 AND b.exact_receipt_protocol=3
                  AND b.exact_revision_scope_sha256=p.exact_revision_scope_sha256
            )))
        AND (p.dataset_uri LIKE 'oss://%' OR p.dataset_uri LIKE 's3://%') AND p.exact_receipt_protocol=3
        AND p.manifest_relative_path='_pangrova/prepared/'||p.fingerprint||'.manifest'
        AND ci.scope_sha256=p.exact_revision_scope_sha256
        AND ((w.write_mode='INSERT' AND ci.base_membership IS NOT DISTINCT FROM p.inherited_membership)
            OR (w.write_mode IN ('UPDATE','MERGE') AND p.base_version>0
                AND (p.dataset_uri LIKE 's3://%' OR p.dataset_uri LIKE 'oss://%')
                AND ci.base_membership=p.inherited_membership)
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

DO $migration$
DECLARE owner_schema TEXT := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE OR REPLACE FUNCTION %1$I.require_ordinary_lance_mutation_members() RETURNS trigger LANGUAGE plpgsql AS $body$
BEGIN
    IF EXISTS (
        SELECT 1 FROM %1$I.managed_source_prepare_invocations i
        JOIN %1$I.managed_source_publications p ON p.fingerprint=i.fingerprint
        JOIN %1$I.write_commit_journal w ON w.query_id=p.execution_id AND w.commit_fingerprint=p.fingerprint
        JOIN %1$I.managed_source_exact_closure_members parent ON parent.fingerprint=p.inherited_membership
        LEFT JOIN %1$I.managed_source_exact_closure_members child ON child.fingerprint=p.fingerprint
            AND child.relative_path=parent.relative_path
        WHERE i.invocation_id=NEW.invocation_id AND i.fingerprint=NEW.fingerprint
            AND w.write_mode IN ('UPDATE','MERGE')
            AND CASE WHEN parent.relative_path=ANY(i.removed_data_paths)
                OR (parent.receipt_fingerprint=p.inherited_membership
                    AND EXISTS (
                        SELECT 1 FROM %1$I.managed_source_publications b
                        WHERE b.fingerprint=p.inherited_membership AND (
                            (%1$I.ordinary_direct_btree_parent(b) AND EXISTS (
                                SELECT 1 FROM %1$I.managed_source_mutation_preparations m
                                WHERE m.fingerprint=b.fingerprint AND %1$I.lance_index_member_path(b.fingerprint,
                                    'CREATE_SCALAR_INDEX',m.sdk_index_members,parent.relative_path)))
                            OR (starts_with(parent.relative_path,'_indices/') AND %1$I.ordinary_remapped_btree_parent(b))
                        )))
                THEN child.relative_path IS NOT NULL
                ELSE child.receipt_fingerprint IS DISTINCT FROM parent.receipt_fingerprint END
    ) THEN RAISE EXCEPTION 'Ordinary mutation seal differs from the retained parent DATA receipts'; END IF;
    IF EXISTS (
        SELECT 1 FROM %1$I.managed_source_publications p
        JOIN %1$I.write_commit_journal w ON w.query_id=p.execution_id AND w.commit_fingerprint=p.fingerprint
        JOIN %1$I.managed_source_exact_closure_members child ON child.fingerprint=p.fingerprint
        WHERE p.fingerprint=NEW.fingerprint AND w.write_mode IN ('UPDATE','MERGE')
            AND child.relative_path NOT LIKE 'data/%%.lance'
    ) THEN RAISE EXCEPTION 'Ordinary stable mutation cannot inherit physical index coverage'; END IF;
    RETURN NEW;
END;
$body$
$definition$,owner_schema);
END;
$migration$;

-- Retain the logical reservation UUID from CREATE and the actual physical successor directory.
CREATE OR REPLACE VIEW managed_lance_btree_invalidations AS
SELECT p.tenant_id,p.catalog_name,p.schema_name,p.table_name,p.table_id,
       b.published_version AS indexed_version,p.published_version AS invalidated_version,
       b.fingerprint AS indexed_membership,p.fingerprint AS invalidated_membership,
       i.target_name AS index_name,i.source_name AS indexed_column,i.field_id,
       lance_scalar_index_uuid(original.fingerprint,'pangrova-lance-scalar-index-uuid-v1') AS index_uuid,
       'INVALIDATED'::text AS status,0::bigint AS covered_rows,
       CASE WHEN remap.lance_maintenance_index_roster IS NOT NULL THEN
           ARRAY[(remap.lance_maintenance_index_roster->>'successor')::uuid]
       WHEN m.sdk_index_members IS NULL THEN
           ARRAY[lance_scalar_index_uuid(original.fingerprint,'pangrova-lance-scalar-index-uuid-v1')]
       ELSE ARRAY(SELECT DISTINCT split_part(k.path,'/',2)::uuid
                  FROM jsonb_object_keys(m.sdk_index_members) k(path) ORDER BY 1)
       END AS physical_segments
FROM managed_source_publications p
JOIN managed_source_publications b ON b.fingerprint=p.inherited_membership
LEFT JOIN iceberg_object_owners remap ON remap.fingerprint=b.fingerprint
    AND remap.maintenance_publication_fingerprint=b.fingerprint AND remap.lance_maintenance_index_roster IS NOT NULL
JOIN managed_source_publications original ON original.fingerprint=CASE
    WHEN remap.fingerprint IS NULL THEN b.fingerprint ELSE b.inherited_membership END
JOIN managed_source_mutation_intents i ON i.execution_id=original.execution_id
JOIN managed_source_mutation_preparations m ON m.execution_id=i.execution_id AND m.fingerprint=original.fingerprint
JOIN managed_source_exact_closure_seals s ON s.fingerprint=p.fingerprint
JOIN managed_source_exact_closure_intents ci ON ci.fingerprint=p.fingerprint
    AND ci.base_membership=b.fingerprint AND ci.scope_sha256=p.exact_revision_scope_sha256
JOIN managed_source_prepare_invocations a ON a.invocation_id=s.invocation_id
    AND a.fingerprint=p.fingerprint AND a.execution_id=p.execution_id
    AND a.state='DRAINED' AND a.response_sha256=s.response_sha256
JOIN iceberg_object_owners o ON o.fingerprint=p.fingerprint AND o.ordinary_publication_fingerprint=p.fingerprint
WHERE p.state='ACCEPTED' AND p.published_version=p.base_version+1 AND p.exact_receipt_protocol=3
    AND b.table_id=p.table_id AND b.tenant_id=p.tenant_id AND b.generation=p.generation
    AND b.catalog_name=p.catalog_name AND b.catalog_incarnation=p.catalog_incarnation
    AND b.catalog_revision=p.catalog_revision AND b.dataset_uri=p.dataset_uri
    AND b.schema_sha256=p.schema_sha256 AND b.exact_revision_scope_sha256=p.exact_revision_scope_sha256
    AND b.published_version=p.base_version AND b.schema_name=p.schema_name AND b.table_name=p.table_name
    AND CASE WHEN remap.fingerprint IS NULL THEN ordinary_direct_btree_parent(b)
        ELSE ordinary_remapped_btree_parent(b) END
    AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members child
        WHERE child.fingerprint=p.fingerprint AND child.relative_path NOT LIKE 'data/%.lance');
