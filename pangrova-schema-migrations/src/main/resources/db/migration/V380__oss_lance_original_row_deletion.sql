-- V296 and V377 retain the original owner, execution, stable IDs, and immutable joined observation.
-- Only DELETE_ROWS can be a managed OSS mutation. Index and schema changes keep their existing scopes.
ALTER TABLE managed_source_mutation_intents ADD CONSTRAINT managed_oss_delete_rows_only CHECK (
    dataset_uri NOT LIKE 'oss://%' OR (operation='DELETE_ROWS' AND base_version>0
        AND base_origin_catalog_revision=catalog_revision AND base_revision_scope_sha256<>''));

-- A row deletion has an observed metadata pair, not an ordinary task writer's transaction.
CREATE OR REPLACE FUNCTION ordinary_append_mutation_parent(parent managed_source_publications)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT (parent).state='ACCEPTED'
        AND (parent).exact_receipt_protocol=3
        AND (parent).published_version=(parent).base_version+1
        AND EXISTS (
            SELECT 1 FROM managed_source_mutation_preparations m
            JOIN managed_source_mutation_intents i USING(execution_id)
            JOIN managed_source_exact_closure_seals s ON s.fingerprint=m.fingerprint
                AND s.invocation_id=m.invocation_id AND s.response_sha256=m.response_sha256
            JOIN managed_source_prepare_invocations a ON a.invocation_id=m.invocation_id
                AND a.fingerprint=m.fingerprint AND a.execution_id=m.execution_id
                AND a.state='DRAINED' AND a.response_sha256=m.response_sha256
            JOIN managed_source_mutation_outputs t ON t.fingerprint=m.fingerprint
                AND t.kind='TRANSACTION' AND t.state='VERIFIED'
                AND t.provider=upper(split_part((parent).dataset_uri,'://',1))
                AND t.relative_path=m.transaction_relative_path AND t.scope_sha256=m.transaction_scope_sha256
                AND t.object_key=m.transaction_object_key AND t.version_id=m.transaction_version_id
                AND t.bytes=m.transaction_size AND t.sha256=m.transaction_sha256
            JOIN managed_source_mutation_outputs f ON f.fingerprint=m.fingerprint
                AND f.kind='MANIFEST' AND f.state='VERIFIED' AND f.provider=t.provider
                AND f.relative_path=s.manifest_relative_path AND f.scope_sha256=t.scope_sha256
            JOIN managed_source_exact_closure_receipts r ON r.fingerprint=f.fingerprint
                AND r.relative_path=f.relative_path AND r.provider=f.provider AND r.scope_sha256=f.scope_sha256
                AND r.object_key=f.object_key AND r.version_id=f.version_id
                AND r.size_bytes=f.bytes AND r.content_sha256=f.sha256
            WHERE m.fingerprint=(parent).fingerprint AND m.execution_id=(parent).execution_id
                AND ((parent).dataset_uri LIKE 's3://%' OR (
                    (parent).dataset_uri LIKE 'oss://%' AND i.operation='DELETE_ROWS'
                    AND i.dataset_uri=(parent).dataset_uri AND i.catalog_revision=(parent).catalog_revision
                    AND i.base_origin_catalog_revision=i.catalog_revision
                    AND i.base_revision_scope_sha256=(parent).exact_revision_scope_sha256
                    AND i.target_revision=(parent).base_revision+1 AND i.base_version=(parent).base_version
                    AND i.base_schema_sha256=(parent).schema_sha256 AND i.target_payload=(parent).payload
                    AND i.table_id=(parent).table_id AND i.generation=(parent).generation
                    AND i.catalog_name=(parent).catalog_name AND i.catalog_incarnation=(parent).catalog_incarnation
                    AND i.tenant_id=(parent).tenant_id AND i.schema_name=(parent).schema_name
                    AND i.table_name=(parent).table_name))
                AND m.transaction_provider=t.provider AND t.scope_sha256=(parent).exact_revision_scope_sha256
                AND f.relative_path=(parent).manifest_relative_path AND f.bytes=(parent).manifest_size
                AND f.sha256=encode((parent).manifest_sha256,'hex')
                AND i.base_membership_id=(parent).inherited_membership
                AND i.target_version=(parent).published_version AND i.target_schema_sha256=(parent).schema_sha256
                AND ((i.operation IN ('RENAME_COLUMN','DROP_COLUMN','ADD_NULL_COLUMN')
                        AND (parent).row_count=i.row_count)
                    OR (i.operation='CHANGE_COLUMN_TYPE' AND (parent).row_count=i.row_count
                        AND s.data_count=1 AND verified_lance_rewrite_data(m.fingerprint))
                    OR (i.operation='DELETE_ROWS' AND (parent).row_count=i.target_row_count
                        AND s.candidate_observation_sha256=m.row_observation_sha256
                        AND s.data_count=m.row_observed_data_count AND s.data_sha256=m.row_observed_data_sha256))
        )
$$;

-- Check exact OSS provenance even after the writer's heavy journal has retired. The two valid
-- parents have separate transaction owners. No Blob, external or maintenance slot qualifies.
CREATE FUNCTION oss_lance_row_parent(parent managed_source_publications)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT (parent).state='ACCEPTED' AND (parent).dataset_uri LIKE 'oss://%'
        AND (parent).exact_receipt_protocol=3 AND (parent).published_version=(parent).base_version+1
        AND EXISTS (
            SELECT 1 FROM managed_source_exact_closure_seals s
            JOIN managed_source_exact_closure_intents ci USING(fingerprint)
            JOIN managed_source_prepare_invocations a ON a.invocation_id=s.invocation_id
                AND a.fingerprint=s.fingerprint AND a.execution_id=(parent).execution_id
                AND a.state='DRAINED' AND a.response_sha256=s.response_sha256
            JOIN managed_source_exact_closure_receipts r ON r.fingerprint=s.fingerprint
                AND r.relative_path=s.manifest_relative_path AND r.provider='OSS'
                AND r.scope_sha256=ci.scope_sha256 AND r.size_bytes=(parent).manifest_size
                AND r.content_sha256=encode((parent).manifest_sha256,'hex')
            WHERE s.fingerprint=(parent).fingerprint AND s.manifest_relative_path=(parent).manifest_relative_path
                AND ci.scope_sha256=(parent).exact_revision_scope_sha256
                AND ci.base_membership IS NOT DISTINCT FROM (parent).inherited_membership
                AND NOT EXISTS (
                    SELECT 1 FROM managed_source_exact_closure_members c
                    JOIN managed_source_exact_closure_receipts d
                      ON d.fingerprint=c.receipt_fingerprint AND d.relative_path=c.relative_path
                    WHERE c.fingerprint=s.fingerprint AND (c.relative_path NOT LIKE 'data/%.lance'
                        OR d.provider<>'OSS' OR d.scope_sha256<>ci.scope_sha256))
                AND (ordinary_append_mutation_parent(parent) OR EXISTS (
                    SELECT 1 FROM iceberg_object_owners o
                    JOIN write_commit_reserved_objects t ON t.fingerprint=o.fingerprint
                        AND t.uri=(parent).dataset_uri||'/'||ordinary_final_transaction_relative(o.fingerprint)
                        AND t.state='VERIFIED' AND t.provider='OSS' AND t.storage_scope=ci.scope_sha256
                    JOIN managed_source_objects x ON x.fingerprint=o.fingerprint
                        AND x.relative_path=ordinary_final_transaction_relative(o.fingerprint)
                        AND x.purpose='SOURCE' AND x.size_bytes=t.bytes
                    JOIN write_commit_reserved_objects f ON f.fingerprint=o.fingerprint
                        AND f.uri=(parent).dataset_uri||'/'||r.relative_path AND f.state='VERIFIED'
                        AND f.provider=r.provider AND f.storage_scope=r.scope_sha256 AND f.object_key=r.object_key
                        AND f.object_version=r.version_id AND f.bytes=r.size_bytes AND f.sha256=(parent).manifest_sha256
                    WHERE o.fingerprint=s.fingerprint AND o.ordinary_publication_fingerprint=o.fingerprint))
        )
$$;

-- V296 separately locks and compares the entire original physical head and accepted base.
CREATE FUNCTION require_oss_lance_delete_parent() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM managed_source_publications p
            WHERE p.fingerprint=NEW.base_membership_id AND oss_lance_row_parent(p)) THEN
        RAISE EXCEPTION 'OSS DELETE_ROWS requires an exact DATA-only ordinary or observed deletion parent';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_oss_lance_delete_parent BEFORE INSERT ON managed_source_mutation_intents
    FOR EACH ROW WHEN (NEW.dataset_uri LIKE 'oss://%') EXECUTE FUNCTION require_oss_lance_delete_parent();
