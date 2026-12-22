-- The DATA-only parent gate from V380 still runs for every OSS mutation.
-- Grant only the original deterministic scalar slot cohort. SDK-selected and official
-- indexes have distinct observation contracts and no OSS authority here.
ALTER TABLE managed_source_mutation_intents DROP CONSTRAINT managed_oss_delete_rows_only,
    ADD CONSTRAINT managed_oss_original_mutation CHECK (
        dataset_uri NOT LIKE 'oss://%' OR (operation IN ('DELETE_ROWS','CREATE_SCALAR_INDEX')
          AND base_version>0 AND base_origin_catalog_revision=catalog_revision AND base_revision_scope_sha256<>''));

CREATE OR REPLACE FUNCTION require_current_lance_index_owner(owner_fingerprint TEXT)
RETURNS managed_source_publications LANGUAGE plpgsql AS $$
DECLARE original managed_source_publications%ROWTYPE;
BEGIN
    SELECT p.* INTO original FROM managed_source_publications p
      JOIN managed_source_mutation_preparations m USING(fingerprint)
      JOIN managed_source_mutation_intents i ON i.execution_id=m.execution_id
      JOIN managed_source_prepare_invocations a ON a.invocation_id=m.invocation_id
      JOIN managed_source_heads h ON h.catalog_name=p.catalog_name AND h.catalog_incarnation=p.catalog_incarnation
          AND h.tenant_id=p.tenant_id AND h.schema_name=p.schema_name AND h.table_name=p.table_name
      JOIN execution_anchor x ON x.execution_id=p.execution_id
      JOIN catalog_definitions d ON d.name=p.catalog_name AND d.incarnation_id=p.catalog_incarnation
          AND d.revision=p.catalog_revision
      JOIN table_control_registry z ON z.catalog_name=p.catalog_name AND z.catalog_incarnation_id=p.catalog_incarnation
          AND z.catalog_revision=p.catalog_revision AND z.schema_name=p.schema_name AND z.table_name=p.table_name
      JOIN table_control_name_reservation n ON n.table_id=z.table_id AND n.catalog_name=z.catalog_name
          AND n.schema_name=z.schema_name AND n.table_name=z.table_name
      WHERE p.fingerprint=owner_fingerprint AND p.state='PREPARING' AND i.operation IN ('CREATE_SCALAR_INDEX','CREATE_OFFICIAL_INDEX')
        AND p.execution_id=i.execution_id AND p.inherited_membership=i.base_membership_id
        AND p.exact_revision_scope_sha256=i.base_revision_scope_sha256
        AND (p.dataset_uri LIKE 's3://%' OR (p.dataset_uri LIKE 'oss://%'
            AND i.operation='CREATE_SCALAR_INDEX' AND m.sdk_index_members IS NULL
            AND i.dataset_uri=p.dataset_uri AND i.base_origin_catalog_revision=p.catalog_revision
            AND EXISTS (SELECT 1 FROM managed_source_publications b
                WHERE b.fingerprint=i.base_membership_id AND b.dataset_uri=p.dataset_uri
                    AND b.exact_revision_scope_sha256=p.exact_revision_scope_sha256
                    AND b.table_id=p.table_id AND b.generation=p.generation
                    AND b.published_version=p.base_version AND oss_lance_row_parent(b))))
        AND m.response_bytes IS NOT NULL AND a.state='DRAINED' AND a.response_sha256=m.response_sha256
        AND m.transaction_uuid=lance_scalar_index_uuid(p.fingerprint,
            CASE i.operation WHEN 'CREATE_SCALAR_INDEX' THEN 'pangrova-lance-scalar-index-transaction-v1'
              WHEN 'CREATE_OFFICIAL_INDEX' THEN 'pangrova-lance-official-index-transaction-v1' END)
        AND h.table_id=p.table_id AND h.dataset_uri=p.dataset_uri AND h.generation=p.generation
        AND h.revision=p.base_revision AND h.visible_version=p.base_version AND h.row_count=i.row_count
        AND h.schema_sha256=i.base_schema_sha256 AND sha256(h.payload)=i.base_payload_sha256
        AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='LANCE'
        AND z.format_table_uuid=p.table_id AND z.format_location=p.dataset_uri
        AND d.state='ACTIVE' AND d.provider='lance' AND x.expires_at>clock_timestamp() AND x.recovery_drain_state<>2
        AND (x.fencing_token>p.intent_owner_token OR
             (x.fencing_token=p.intent_owner_token AND x.owner_id=p.intent_owner_id
                  AND x.owner_incarnation=p.intent_owner_incarnation))
      FOR SHARE OF p,m,i,a,h,x,d,z,n;
    IF NOT FOUND THEN RAISE EXCEPTION 'Original index outputs require their live joined original index publication'; END IF;
    RETURN original;
END $$;

CREATE OR REPLACE FUNCTION require_original_lance_index_slot(s write_commit_reserved_objects,o iceberg_object_owners,
    inserting BOOLEAN) RETURNS void LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE; control_table UUID; relative TEXT; prefix TEXT; operation TEXT; members JSONB;
BEGIN
    p:=require_current_lance_index_owner((o).index_publication_fingerprint);
    SELECT table_id INTO STRICT control_table FROM table_control_registry
      WHERE catalog_name=p.catalog_name AND catalog_incarnation_id=p.catalog_incarnation
        AND catalog_revision=p.catalog_revision AND schema_name=p.schema_name AND table_name=p.table_name
        AND state='ACTIVE' AND format='LANCE' AND format_table_uuid=p.table_id AND format_location=p.dataset_uri;
    IF (s).format_table_uuid IS NOT NULL OR (s).base_snapshot IS NOT NULL OR (s).issued_event IS NOT NULL
        OR (s).ordinary_slot_role IS NOT NULL OR (s).ordinary_data_ordinal IS NOT NULL
        OR (s).control_table_id<>control_table OR (s).execution_id<>p.execution_id
        OR (s).tenant_id<>p.tenant_id OR (s).catalog_name<>p.catalog_name
        OR (s).catalog_incarnation<>p.catalog_incarnation OR (s).catalog_revision<>p.catalog_revision
        OR (s).schema_name<>p.schema_name OR (s).table_name<>p.table_name
        OR (s).table_root<>p.dataset_uri OR (s).storage_scope<>p.exact_revision_scope_sha256
        OR (s).provider IS DISTINCT FROM upper(split_part(p.dataset_uri,'://',1))
        OR (s).object_key IS DISTINCT FROM regexp_replace((s).uri,'^(s3|oss)://[^/]+/','')
        OR left((s).uri,length(p.dataset_uri)+1)<>p.dataset_uri||'/' THEN
        RAISE EXCEPTION 'Index physical slot differs from its original accepted publication';
    END IF;
    relative:=substring((s).uri FROM length(p.dataset_uri)+2);
    SELECT i.operation,m.sdk_index_members INTO STRICT operation,members FROM managed_source_mutation_intents i
        JOIN managed_source_mutation_preparations m USING(execution_id) WHERE m.fingerprint=p.fingerprint;
    prefix:=lance_index_publication_prefix(p.fingerprint,operation);
    IF members IS NOT NULL AND starts_with(relative,'_indices/') THEN
        IF operation<>'CREATE_SCALAR_INDEX' OR (members->relative) IS DISTINCT FROM
                jsonb_build_object('bytes',(s).bytes,'sha256',encode((s).sha256,'hex')) THEN
            RAISE EXCEPTION 'Index slot differs from its original SDK segment roster';
        END IF;
    ELSIF starts_with(relative,prefix) AND length(relative)>length(prefix)
           AND relative~'^[A-Za-z0-9/_.=-]+$' AND relative!~'(^|/)[.]{1,2}(/|$)'
           AND relative!~'//|/$'
           AND (operation='CREATE_SCALAR_INDEX' OR substring(relative FROM length(prefix)+1)
             ~'^(index[.]idx|auxiliary[.]idx|metadata[.]lance|part_(0|[1-9][0-9]*)_(docs|invert|tokens)[.]lance)$') THEN
        IF (s).bytes NOT BETWEEN 1 AND 67108864 OR (inserting AND
            (SELECT count(*)>=256 OR COALESCE(sum(w.bytes),0)+(s).bytes>67108864
                 FROM write_commit_reserved_objects w WHERE w.fingerprint=p.fingerprint
                    AND starts_with(w.uri,p.dataset_uri||'/'||prefix))) THEN
            RAISE EXCEPTION 'Index member exceeds its existing bounded original output roster';
        END IF;
    ELSIF relative IN (p.manifest_relative_path,lance_index_publication_transaction(p.fingerprint,p.base_version,operation)) THEN
        IF (s).bytes NOT BETWEEN 1 AND 8388608 THEN
            RAISE EXCEPTION 'Index metadata exceeds its existing bounded original output';
        END IF;
    ELSE RAISE EXCEPTION 'Index slot is not an original index or metadata member';
    END IF;
END $$;

-- A read proof only. It confers neither ordinary APPEND nor index invalidation rights.
CREATE FUNCTION oss_lance_observed_btree(parent managed_source_publications)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT (parent).state='ACCEPTED' AND (parent).dataset_uri LIKE 'oss://%'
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
                AND t.provider='OSS' AND t.provider=m.transaction_provider
                AND t.storage_scope=m.transaction_scope_sha256 AND t.object_key=m.transaction_object_key
                AND t.object_version=m.transaction_version_id AND t.bytes=m.transaction_size
                AND encode(t.sha256,'hex')=m.transaction_sha256
            JOIN write_commit_reserved_objects f ON f.fingerprint=m.fingerprint
                AND f.uri=(parent).dataset_uri||'/'||s.manifest_relative_path AND f.state='VERIFIED'
                AND f.provider='OSS' AND f.storage_scope=t.storage_scope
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
                AND i.dataset_uri=(parent).dataset_uri AND i.catalog_revision=(parent).catalog_revision
                AND i.base_revision_scope_sha256=t.storage_scope AND m.sdk_index_members IS NULL
                AND EXISTS (SELECT 1 FROM managed_source_publications b
                    WHERE b.fingerprint=i.base_membership_id AND b.dataset_uri=(parent).dataset_uri
                      AND b.exact_revision_scope_sha256=t.storage_scope AND oss_lance_row_parent(b))
                AND NOT EXISTS (
                    SELECT 1 FROM managed_source_exact_closure_members x
                    JOIN managed_source_exact_closure_receipts e
                      ON e.fingerprint=x.receipt_fingerprint AND e.relative_path=x.relative_path
                    LEFT JOIN write_commit_reserved_objects w
                      ON w.fingerprint=e.fingerprint AND w.uri=(parent).dataset_uri||'/'||e.relative_path
                    WHERE x.fingerprint=m.fingerprint AND (
                        e.provider<>'OSS' OR e.scope_sha256<>t.storage_scope
                        OR (x.relative_path NOT LIKE 'data/%.lance' AND (
                            w.state IS DISTINCT FROM 'VERIFIED' OR w.provider<>e.provider
                            OR w.storage_scope<>e.scope_sha256 OR w.object_key<>e.object_key
                            OR w.object_version IS DISTINCT FROM e.version_id OR w.bytes<>e.size_bytes
                            OR encode(w.sha256,'hex')<>e.content_sha256))))
                AND EXISTS (SELECT 1 FROM managed_source_exact_closure_members x
                    WHERE x.fingerprint=m.fingerprint AND x.receipt_fingerprint=m.fingerprint
                      AND lance_index_member_path(m.fingerprint,'CREATE_SCALAR_INDEX',m.sdk_index_members,x.relative_path))
                AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members x
                    WHERE x.fingerprint=m.fingerprint AND x.relative_path NOT LIKE 'data/%.lance'
                      AND (x.receipt_fingerprint<>m.fingerprint
                        OR NOT lance_index_member_path(m.fingerprint,'CREATE_SCALAR_INDEX',m.sdk_index_members,x.relative_path)))
        )
$$;
