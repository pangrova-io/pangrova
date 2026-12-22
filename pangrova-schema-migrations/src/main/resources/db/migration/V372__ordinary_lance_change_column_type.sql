-- Retire one physical field and allocate its replacement in the same original mutation.
-- Existing metadata-only changes must not obtain a third write slot.
ALTER TABLE managed_source_mutation_intents
    ADD COLUMN allocated_field_id INTEGER,
    DROP CONSTRAINT managed_source_mutation_change_shape,
    ADD CONSTRAINT managed_source_mutation_change_shape CHECK(
        (operation='CHANGE_COLUMN_TYPE' AND target_schema_sha256<>base_schema_sha256
            AND dataset_uri LIKE 's3://%' AND base_revision_scope_sha256<>''
            AND row_count BETWEEN 1 AND 4096
            AND field_id IS NOT NULL AND allocated_field_id IS NOT NULL AND allocated_field_id>field_id
            AND source_name IS NOT NULL AND lower(source_name)<>'_pangrova_logical_row_id'
            AND target_name IS NULL AND selected_row_ids IS NULL AND target_row_count IS NULL
            AND field_arrow_schema IS NOT NULL AND octet_length(field_arrow_schema) BETWEEN 1 AND 65536
            AND field_allocation_id IS NOT NULL AND field_allocation_id ~ '^[0-9a-f]{64}$')
        OR (allocated_field_id IS NULL AND (
            (operation='RENAME_COLUMN' AND target_schema_sha256<>base_schema_sha256
                AND field_id IS NOT NULL AND source_name IS NOT NULL
                AND target_name IS NOT NULL AND target_name<>source_name
                AND selected_row_ids IS NULL AND target_row_count IS NULL
                AND field_arrow_schema IS NULL AND field_allocation_id IS NULL)
            OR (operation='DROP_COLUMN' AND target_schema_sha256<>base_schema_sha256
                AND field_id IS NOT NULL AND source_name IS NOT NULL AND lower(source_name)<>'_pangrova_logical_row_id'
                AND target_name IS NULL AND selected_row_ids IS NULL AND target_row_count IS NULL
                AND field_arrow_schema IS NULL AND field_allocation_id IS NULL)
            OR (operation='DELETE_ROWS' AND target_schema_sha256=base_schema_sha256
                AND field_id IS NULL AND source_name IS NULL AND target_name IS NULL
                AND selected_row_ids IS NOT NULL AND cardinality(selected_row_ids) BETWEEN 1 AND 4096
                AND array_ndims(selected_row_ids)=1 AND array_lower(selected_row_ids,1)=1
                AND array_position(selected_row_ids,NULL) IS NULL AND target_row_count IS NOT NULL
                AND target_row_count>=0 AND target_row_count=row_count-cardinality(selected_row_ids)
                AND field_arrow_schema IS NULL AND field_allocation_id IS NULL)
            OR (operation='ADD_NULL_COLUMN' AND target_schema_sha256<>base_schema_sha256
                AND field_id IS NOT NULL AND source_name IS NULL
                AND target_name IS NOT NULL AND lower(target_name)<>'_pangrova_logical_row_id'
                AND selected_row_ids IS NULL AND target_row_count IS NULL
                AND field_arrow_schema IS NOT NULL AND octet_length(field_arrow_schema) BETWEEN 1 AND 65536
                AND field_allocation_id IS NOT NULL AND field_allocation_id ~ '^[0-9a-f]{64}$')
            OR (operation='CREATE_SCALAR_INDEX' AND target_schema_sha256=base_schema_sha256
                AND field_id IS NOT NULL AND field_id>=0 AND source_name IS NOT NULL
                AND lower(source_name)<>'_pangrova_logical_row_id' AND target_name IS NOT NULL
                AND selected_row_ids IS NULL AND target_row_count IS NULL AND row_count>0
                AND field_arrow_schema IS NULL AND field_allocation_id IS NULL)
            OR (operation='CREATE_OFFICIAL_INDEX' AND target_schema_sha256=base_schema_sha256
                AND field_id IS NOT NULL AND field_id>=0 AND source_name IS NOT NULL
                AND lower(source_name)<>'_pangrova_logical_row_id' AND target_name IS NOT NULL
                AND selected_row_ids IS NULL AND target_row_count IS NULL AND row_count BETWEEN 1 AND 4096
                AND field_arrow_schema IS NULL AND field_allocation_id IS NULL)
            OR (operation='INITIALIZE_REALTIME_EVENT' AND target_schema_sha256=base_schema_sha256
                AND base_version=1 AND target_version=2 AND row_count=0
                AND field_id IS NULL AND source_name IS NULL AND target_name IS NULL
                AND selected_row_ids IS NULL AND target_row_count IS NULL
                AND field_arrow_schema IS NULL AND field_allocation_id IS NULL)
        ))
    );

ALTER TABLE managed_source_mutation_outputs
    DROP CONSTRAINT managed_source_mutation_outputs_kind_check,
    ADD CONSTRAINT managed_source_mutation_outputs_kind_check CHECK(
        kind IN ('MANIFEST','TRANSACTION') OR (kind='DATA' AND provider='S3' AND bytes<=524288));

-- V296 still enforces reservation, scope, object key and one-way output progress.
CREATE FUNCTION require_original_lance_rewrite_output() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM managed_source_mutation_preparations m
        JOIN managed_source_mutation_intents i USING(execution_id)
        JOIN managed_source_exact_closure_seals b ON b.fingerprint=i.base_membership_id AND b.data_count=1
        JOIN managed_source_exact_closure_members c ON c.fingerprint=b.fingerprint
        WHERE m.fingerprint=NEW.fingerprint AND i.operation='CHANGE_COLUMN_TYPE'
            AND m.field_allocation_id=i.field_allocation_id AND starts_with(c.relative_path,'data/')
            AND c.relative_path<>NEW.relative_path
            AND NEW.relative_path='data/'||m.transaction_uuid::text||'.lance') THEN
        RAISE EXCEPTION 'Replacement DATA requires its original type allocation and transaction';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_original_lance_rewrite_output
    BEFORE INSERT ON managed_source_mutation_outputs FOR EACH ROW WHEN (NEW.kind='DATA')
    EXECUTE FUNCTION require_original_lance_rewrite_output();

-- No borrowed member can stand in for the newly written DATA. Reuse this check for
-- subsequent appends even after the original write journal has been collected.
CREATE FUNCTION verified_lance_rewrite_data(candidate TEXT)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT EXISTS (
        SELECT 1 FROM managed_source_mutation_outputs o
        JOIN managed_source_exact_closure_members c USING(fingerprint,relative_path)
        JOIN managed_source_exact_closure_receipts r USING(fingerprint,relative_path)
        WHERE o.fingerprint=candidate AND o.kind='DATA' AND o.state='VERIFIED'
            AND c.receipt_fingerprint=o.fingerprint
            AND (r.provider,r.scope_sha256,r.object_key,r.version_id,r.size_bytes,r.content_sha256)
                = (o.provider,o.scope_sha256,o.object_key,o.version_id,o.bytes,o.sha256))
$$;

-- V346 independently binds the two original metadata receipts on acceptance.
CREATE FUNCTION require_verified_lance_rewrite_seal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM managed_source_mutation_preparations m
        JOIN managed_source_mutation_intents i USING(execution_id)
        WHERE m.fingerprint=NEW.fingerprint AND i.operation='CHANGE_COLUMN_TYPE')
        AND (NEW.data_count<>1 OR NOT verified_lance_rewrite_data(NEW.fingerprint)) THEN
        RAISE EXCEPTION 'Type change seal requires the verified replacement as its only DATA';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_verified_lance_rewrite_seal
    BEFORE INSERT ON managed_source_exact_closure_seals FOR EACH ROW
    EXECUTE FUNCTION require_verified_lance_rewrite_seal();

CREATE OR REPLACE FUNCTION ordinary_append_mutation_parent(parent managed_source_publications)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT (parent).state='ACCEPTED' AND (parent).dataset_uri LIKE 's3://%'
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
                AND t.kind='TRANSACTION' AND t.state='VERIFIED' AND t.provider='S3'
                AND t.relative_path=m.transaction_relative_path AND t.scope_sha256=m.transaction_scope_sha256
                AND t.object_key=m.transaction_object_key AND t.version_id=m.transaction_version_id
                AND t.bytes=m.transaction_size AND t.sha256=m.transaction_sha256
            JOIN managed_source_mutation_outputs f ON f.fingerprint=m.fingerprint
                AND f.kind='MANIFEST' AND f.state='VERIFIED' AND f.provider='S3'
                AND f.relative_path=s.manifest_relative_path AND f.scope_sha256=t.scope_sha256
            JOIN managed_source_exact_closure_receipts r ON r.fingerprint=f.fingerprint
                AND r.relative_path=f.relative_path AND r.provider=f.provider AND r.scope_sha256=f.scope_sha256
                AND r.object_key=f.object_key AND r.version_id=f.version_id
                AND r.size_bytes=f.bytes AND r.content_sha256=f.sha256
            WHERE m.fingerprint=(parent).fingerprint AND m.execution_id=(parent).execution_id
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
