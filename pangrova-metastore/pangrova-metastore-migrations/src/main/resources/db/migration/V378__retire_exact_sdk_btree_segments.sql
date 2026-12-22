-- The original SDK roster is immutable after join. Retire it as one index
-- only when all three physical directories are independently covered by
-- this publication's exact receipts. Never infer a directory from a name.
CREATE OR REPLACE FUNCTION ordinary_direct_btree_parent(parent managed_source_publications)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT (parent).state='ACCEPTED' AND (parent).dataset_uri LIKE 's3://%'
        AND (parent).exact_receipt_protocol=3
        AND (parent).published_version=(parent).base_version+1
        AND EXISTS (
            SELECT 1 FROM managed_source_mutation_preparations m
            JOIN managed_source_mutation_intents i USING(execution_id)
            JOIN managed_source_exact_closure_seals s ON s.fingerprint=m.fingerprint
                AND s.invocation_id=m.invocation_id AND s.response_sha256=m.response_sha256
                AND s.candidate_observation_sha256=sha256(m.index_observation_response)
            JOIN managed_source_prepare_invocations a ON a.invocation_id=m.invocation_id
                AND a.fingerprint=m.fingerprint AND a.execution_id=m.execution_id
                AND a.state='DRAINED' AND a.response_sha256=m.response_sha256
            JOIN managed_source_prepare_invocations observed ON observed.invocation_id=m.index_observation_invocation_id
                AND observed.fingerprint=m.fingerprint AND observed.state='DRAINED'
                AND observed.response_sha256=s.candidate_observation_sha256
            JOIN iceberg_object_owners o ON o.fingerprint=m.fingerprint AND o.index_publication_fingerprint=m.fingerprint
            JOIN write_commit_reserved_objects t ON t.fingerprint=m.fingerprint
                AND t.uri=(parent).dataset_uri||'/'||m.transaction_relative_path AND t.state='VERIFIED'
                AND t.provider='S3' AND t.provider=m.transaction_provider
                AND t.storage_scope=m.transaction_scope_sha256 AND t.object_key=m.transaction_object_key
                AND t.object_version=m.transaction_version_id AND t.bytes=m.transaction_size
                AND encode(t.sha256,'hex')=m.transaction_sha256
            JOIN write_commit_reserved_objects f ON f.fingerprint=m.fingerprint
                AND f.uri=(parent).dataset_uri||'/'||s.manifest_relative_path AND f.state='VERIFIED'
                AND f.provider='S3' AND f.storage_scope=t.storage_scope
            JOIN managed_source_exact_closure_receipts r ON r.fingerprint=f.fingerprint
                AND r.relative_path=s.manifest_relative_path AND r.provider=f.provider AND r.scope_sha256=f.storage_scope
                AND r.object_key=f.object_key AND r.version_id=f.object_version
                AND r.size_bytes=f.bytes AND r.content_sha256=encode(f.sha256,'hex')
            WHERE m.fingerprint=(parent).fingerprint AND m.execution_id=(parent).execution_id
                AND i.operation='CREATE_SCALAR_INDEX' AND i.table_id=(parent).table_id
                AND i.base_membership_id=(parent).inherited_membership
                AND i.target_version=(parent).published_version AND i.target_schema_sha256=(parent).schema_sha256
                AND i.row_count=(parent).row_count AND i.row_count>0
                AND t.storage_scope=(parent).exact_revision_scope_sha256
                AND s.manifest_relative_path=(parent).manifest_relative_path
                AND f.bytes=(parent).manifest_size AND f.sha256=(parent).manifest_sha256
                AND m.transaction_relative_path=lance_scalar_index_transaction(m.fingerprint,(parent).base_version)
                AND (m.sdk_index_members IS NULL OR (
                    (SELECT count(DISTINCT split_part(k.path,'/',2))
                        FROM jsonb_object_keys(m.sdk_index_members) k(path))=3
                    AND (SELECT count(*) FROM managed_source_exact_closure_members d
                        WHERE d.fingerprint=m.fingerprint AND d.relative_path LIKE 'data/%.lance')=3
                    AND NOT EXISTS (SELECT 1 FROM jsonb_each(m.sdk_index_members) member
                        WHERE NOT EXISTS (
                            SELECT 1 FROM managed_source_exact_closure_members x
                            JOIN managed_source_exact_closure_receipts e
                                ON e.fingerprint=x.receipt_fingerprint AND e.relative_path=x.relative_path
                            JOIN write_commit_reserved_objects w
                                ON w.fingerprint=e.fingerprint AND w.uri=(parent).dataset_uri||'/'||e.relative_path
                            WHERE x.fingerprint=m.fingerprint AND x.receipt_fingerprint=m.fingerprint
                                AND x.relative_path=member.key AND w.state='VERIFIED' AND e.provider='S3'
                                AND e.scope_sha256=t.storage_scope AND w.storage_scope=e.scope_sha256
                                AND w.provider=e.provider AND w.object_key=e.object_key AND w.object_version=e.version_id
                                AND w.bytes=e.size_bytes AND encode(w.sha256,'hex')=e.content_sha256
                                AND member.value=jsonb_build_object('bytes',e.size_bytes,'sha256',e.content_sha256)
                        ))
                ))
                AND EXISTS (SELECT 1 FROM managed_source_exact_closure_members x
                    WHERE x.fingerprint=m.fingerprint AND x.receipt_fingerprint=m.fingerprint
                      AND lance_index_member_path(m.fingerprint,'CREATE_SCALAR_INDEX',m.sdk_index_members,x.relative_path))
                AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members x
                    WHERE x.fingerprint=m.fingerprint AND x.relative_path NOT LIKE 'data/%.lance'
                      AND (x.receipt_fingerprint<>m.fingerprint
                        OR NOT lance_index_member_path(m.fingerprint,'CREATE_SCALAR_INDEX',m.sdk_index_members,x.relative_path)))
        )
$$;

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
                        JOIN %1$I.managed_source_mutation_preparations m ON m.fingerprint=b.fingerprint
                        WHERE b.fingerprint=p.inherited_membership AND %1$I.ordinary_direct_btree_parent(b)
                          AND %1$I.lance_index_member_path(b.fingerprint,'CREATE_SCALAR_INDEX',
                              m.sdk_index_members,parent.relative_path)))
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

-- An operator can inspect this immutable transition even after an index
-- with the same name is rebuilt. Coverage belongs to one exact snapshot.
-- The final owner gate above checks the original write mode while the
-- write journal is live. After retirement only the sealed ordinary
-- successor can attest that it inherited and invalidated this BTree.
-- index_uuid is the logical reservation. Only physical_segments names SDK directories.
CREATE OR REPLACE VIEW managed_lance_btree_invalidations AS
SELECT p.tenant_id,p.catalog_name,p.schema_name,p.table_name,p.table_id,
       b.published_version AS indexed_version,p.published_version AS invalidated_version,
       b.fingerprint AS indexed_membership,p.fingerprint AS invalidated_membership,
       i.target_name AS index_name,i.source_name AS indexed_column,i.field_id,
       lance_scalar_index_uuid(b.fingerprint,'pangrova-lance-scalar-index-uuid-v1') AS index_uuid,
       'INVALIDATED'::text AS status,0::bigint AS covered_rows,
       CASE WHEN m.sdk_index_members IS NULL THEN
           ARRAY[lance_scalar_index_uuid(b.fingerprint,'pangrova-lance-scalar-index-uuid-v1')]
       ELSE ARRAY(SELECT DISTINCT split_part(k.path,'/',2)::uuid
                  FROM jsonb_object_keys(m.sdk_index_members) k(path) ORDER BY 1)
       END AS physical_segments
FROM managed_source_publications p
JOIN managed_source_publications b ON b.fingerprint=p.inherited_membership
JOIN managed_source_mutation_intents i ON i.execution_id=b.execution_id
JOIN managed_source_mutation_preparations m ON m.execution_id=b.execution_id AND m.fingerprint=b.fingerprint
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
    AND b.published_version=p.base_version AND ordinary_direct_btree_parent(b)
    AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members child
        WHERE child.fingerprint=p.fingerprint AND child.relative_path NOT LIKE 'data/%.lance');
