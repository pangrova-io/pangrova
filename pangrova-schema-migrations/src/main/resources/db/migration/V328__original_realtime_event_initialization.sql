-- Original empty event table initialization: one accepted v1, two verified
-- metadata outputs and an independently joined official SDK v2 observation.
-- Reuse the existing mutation owner and observation fields; no new state or table.
ALTER TABLE managed_source_mutation_intents
    DROP CONSTRAINT managed_source_mutation_change_shape,
    ADD CONSTRAINT managed_source_mutation_change_shape CHECK(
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
    );

CREATE OR REPLACE FUNCTION verify_managed_source_schema_mutation_preparation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    p managed_source_publications%ROWTYPE;
    i managed_source_mutation_intents%ROWTYPE;
    issued managed_source_prepare_invocations%ROWTYPE;
    observed managed_source_prepare_invocations%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original source mutation evidence is immutable'; END IF;
    IF TG_OP='UPDATE' THEN
        IF (to_jsonb(NEW)-ARRAY['response_bytes','response_sha256','transaction_relative_path',
                'transaction_provider','transaction_scope_sha256','transaction_object_key','transaction_version_id',
                'transaction_size','transaction_sha256','row_observation_request','row_observation_response',
                'row_observation_sha256','row_observed_data_count','row_observed_data_sha256',
                'index_observation_invocation_id','index_observation_request','index_observation_response'])
              IS DISTINCT FROM
           (to_jsonb(OLD)-ARRAY['response_bytes','response_sha256','transaction_relative_path',
                'transaction_provider','transaction_scope_sha256','transaction_object_key','transaction_version_id',
                'transaction_size','transaction_sha256','row_observation_request','row_observation_response',
                'row_observation_sha256','row_observed_data_count','row_observed_data_sha256',
                'index_observation_invocation_id','index_observation_request','index_observation_response'])
           OR (OLD.response_bytes IS NOT NULL AND ROW(NEW.response_bytes,NEW.response_sha256)
                 IS DISTINCT FROM ROW(OLD.response_bytes,OLD.response_sha256))
           OR (OLD.row_observation_sha256 IS NOT NULL AND
                 ROW(NEW.row_observation_request,NEW.row_observation_response,NEW.row_observation_sha256,
                     NEW.row_observed_data_count,NEW.row_observed_data_sha256)
                 IS DISTINCT FROM ROW(OLD.row_observation_request,OLD.row_observation_response,
                     OLD.row_observation_sha256,OLD.row_observed_data_count,OLD.row_observed_data_sha256))
           OR (OLD.transaction_relative_path IS NOT NULL AND ROW(NEW.transaction_relative_path,NEW.transaction_provider,
                 NEW.transaction_scope_sha256,NEW.transaction_object_key,NEW.transaction_version_id,
                 NEW.transaction_size,NEW.transaction_sha256)
                 IS DISTINCT FROM ROW(OLD.transaction_relative_path,OLD.transaction_provider,
                 OLD.transaction_scope_sha256,OLD.transaction_object_key,OLD.transaction_version_id,
                 OLD.transaction_size,OLD.transaction_sha256)) THEN
            RAISE EXCEPTION 'Original source mutation evidence is immutable';
        END IF;
    END IF;
    IF TG_OP='UPDATE' AND ((OLD.index_observation_invocation_id IS NOT NULL AND
            ROW(NEW.index_observation_invocation_id,NEW.index_observation_request)
            IS DISTINCT FROM ROW(OLD.index_observation_invocation_id,OLD.index_observation_request))
        OR (OLD.index_observation_response IS NOT NULL AND
            NEW.index_observation_response IS DISTINCT FROM OLD.index_observation_response)) THEN
        RAISE EXCEPTION 'Original scalar index observation evidence is immutable';
    END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    SELECT * INTO i FROM managed_source_mutation_intents WHERE execution_id=NEW.execution_id;
    SELECT * INTO issued FROM managed_source_prepare_invocations WHERE invocation_id=NEW.invocation_id FOR SHARE;
    IF p.execution_id IS DISTINCT FROM i.execution_id OR p.inherited_membership IS DISTINCT FROM i.base_membership_id
        OR p.catalog_name<>i.catalog_name OR p.catalog_incarnation<>i.catalog_incarnation
        OR p.catalog_revision<>i.catalog_revision OR p.tenant_id<>i.tenant_id OR p.table_id<>i.table_id
        OR p.dataset_uri<>i.dataset_uri OR p.generation<>i.generation OR p.base_revision<>i.base_revision
        OR p.base_version<>i.base_version OR p.published_version<>i.target_version
        OR p.exact_revision_scope_sha256 IS DISTINCT FROM i.base_revision_scope_sha256
        OR p.manifest_relative_path <> '_pangrova/prepared/'||p.fingerprint||'.manifest'
        OR NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_intents c
            WHERE c.fingerprint=p.fingerprint AND c.base_membership=i.base_membership_id)
        OR issued.execution_id<>i.execution_id OR issued.fingerprint<>p.fingerprint OR issued.page_index<>0
        OR issued.after_path<>'' OR issued.request_sha256<>NEW.request_sha256 THEN
        RAISE EXCEPTION 'Source mutation requires the exact reserved source and original issued request';
    END IF;
    IF i.operation='INITIALIZE_REALTIME_EVENT' AND NOT EXISTS (
        SELECT 1 FROM managed_source_publications b
        JOIN managed_source_exact_closure_seals c ON c.fingerprint=b.fingerprint
        JOIN iceberg_object_owners o ON o.ordinary_publication_fingerprint=b.fingerprint
          AND o.fingerprint=b.fingerprint
        JOIN write_commit_reserved_objects t ON t.fingerprint=b.fingerprint
          AND t.uri=b.dataset_uri||'/'||ordinary_final_transaction_relative(b.fingerprint)
          AND t.state='VERIFIED' AND t.provider=upper(split_part(b.dataset_uri,'://',1))
          AND t.storage_scope=b.exact_revision_scope_sha256
        JOIN managed_source_objects x ON x.fingerprint=b.fingerprint
          AND x.relative_path=ordinary_final_transaction_relative(b.fingerprint)
          AND x.purpose='SOURCE' AND x.size_bytes=t.bytes
        WHERE b.fingerprint=i.base_membership_id AND b.state='ACCEPTED'
          AND b.base_version=0 AND b.published_version=1 AND b.row_count=0
          AND c.data_count=0 AND p.published_version=2 AND i.row_count=0
          AND i.target_schema_sha256=i.base_schema_sha256
    ) THEN
        RAISE EXCEPTION 'Realtime initialization requires the original accepted empty CREATE receipt';
    END IF;
    IF TG_OP='INSERT' AND (p.state<>'PREPARING' OR issued.state<>'ISSUED'
        OR NEW.response_bytes IS NOT NULL OR NEW.transaction_relative_path IS NOT NULL
        OR NEW.row_observation_sha256 IS NOT NULL OR NEW.index_observation_invocation_id IS NOT NULL) THEN
        RAISE EXCEPTION 'Source mutation issuance cannot contain later evidence';
    END IF;
    IF NEW.response_bytes IS NOT NULL AND
        (issued.state<>'DRAINED' OR issued.response_sha256 IS DISTINCT FROM NEW.response_sha256) THEN
        RAISE EXCEPTION 'Mutation response must match the original joined producer receipt';
    END IF;
    IF NEW.transaction_relative_path IS NOT NULL AND
        (NEW.transaction_scope_sha256<>p.exact_revision_scope_sha256
        OR NEW.transaction_provider<>upper(split_part(p.dataset_uri,'://',1))
        OR NEW.transaction_object_key<>regexp_replace(p.dataset_uri,'^[a-z0-9]+://[^/]+/','')
             ||'/'||NEW.transaction_relative_path) THEN
        RAISE EXCEPTION 'Source mutation transaction must retain its exact storage revision';
    END IF;
    IF NEW.row_observation_sha256 IS NOT NULL AND (
        i.operation<>'DELETE_ROWS' OR NEW.response_bytes IS NULL
        OR (SELECT count(*) FROM managed_source_mutation_outputs o
                WHERE o.fingerprint=p.fingerprint AND o.state='VERIFIED')<>2
        OR (OLD.row_observation_sha256 IS NULL AND p.state<>'PREPARING')
    ) THEN
        RAISE EXCEPTION 'Row mutation observation requires its original joined and verified candidate outputs';
    END IF;
    IF NEW.index_observation_invocation_id IS NOT NULL THEN
        SELECT * INTO observed FROM managed_source_prepare_invocations
            WHERE invocation_id=NEW.index_observation_invocation_id FOR SHARE;
        -- The official MemWAL index is inline metadata. Its original two
        -- mutation slots are not a scalar/vector index member publication.
        IF i.operation='INITIALIZE_REALTIME_EVENT' THEN
            IF NOT FOUND OR NEW.response_bytes IS NULL OR p.base_version<>1 OR i.row_count<>0
                OR observed.fingerprint<>p.fingerprint OR observed.execution_id<>p.execution_id
                OR observed.page_index<>1 OR observed.after_path<>p.manifest_relative_path
                OR observed.request_sha256<>sha256(NEW.index_observation_request)
                OR (SELECT count(*) FROM managed_source_mutation_outputs w
                    WHERE w.fingerprint=p.fingerprint AND w.state='VERIFIED')<>2
                OR (OLD.index_observation_invocation_id IS NULL AND p.state<>'PREPARING')
                OR (NEW.index_observation_response IS NULL AND observed.state<>'ISSUED')
                OR (NEW.index_observation_response IS NOT NULL AND
                    (observed.state<>'DRAINED' OR
                        observed.response_sha256<>sha256(NEW.index_observation_response))) THEN
                RAISE EXCEPTION 'Realtime observation requires its independently issued two metadata receipts';
            END IF;
        ELSIF i.operation NOT IN ('CREATE_SCALAR_INDEX','CREATE_OFFICIAL_INDEX') OR NOT FOUND OR NEW.response_bytes IS NULL
            OR observed.fingerprint<>p.fingerprint OR observed.execution_id<>p.execution_id
            OR observed.page_index<>1 OR observed.after_path<>p.manifest_relative_path
            OR observed.request_sha256<>sha256(NEW.index_observation_request)
            OR NOT EXISTS (SELECT 1 FROM iceberg_object_owners o
                WHERE o.index_publication_fingerprint=p.fingerprint AND o.fingerprint=p.fingerprint)
            OR NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects w WHERE w.fingerprint=p.fingerprint
                AND starts_with(w.uri,p.dataset_uri||'/'||lance_index_publication_prefix(p.fingerprint,i.operation)))
            OR (i.operation='CREATE_OFFICIAL_INDEX' AND
                NOT require_official_index_roster(p.fingerprint,p.dataset_uri,i.operation))
            OR EXISTS (SELECT 1 FROM write_commit_reserved_objects w WHERE w.fingerprint=p.fingerprint
                AND w.state<>'VERIFIED')
            OR NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects w WHERE w.fingerprint=p.fingerprint
                AND w.uri=p.dataset_uri||'/'||p.manifest_relative_path AND w.state='VERIFIED')
            OR NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects w WHERE w.fingerprint=p.fingerprint
                AND w.uri=p.dataset_uri||'/'||lance_index_publication_transaction(p.fingerprint,p.base_version,i.operation)
                AND w.state='VERIFIED')
            OR (OLD.index_observation_invocation_id IS NULL AND p.state<>'PREPARING')
            OR (NEW.index_observation_response IS NULL AND observed.state<>'ISSUED')
            OR (NEW.index_observation_response IS NOT NULL AND
                (observed.state<>'DRAINED' OR observed.response_sha256<>sha256(NEW.index_observation_response))) THEN
            RAISE EXCEPTION 'Index observation requires its original independently issued candidate receipts';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION require_managed_lance_blob_source_seal() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE s managed_lance_blob_stages%ROWTYPE;
        p managed_source_publications%ROWTYPE;
        inherited_count BIGINT;
        row_intent managed_source_mutation_intents%ROWTYPE;
        row_preparation managed_source_mutation_preparations%ROWTYPE;
        index_publication managed_source_publications%ROWTYPE;
BEGIN
    SELECT * INTO s FROM managed_lance_blob_stages WHERE fingerprint=NEW.fingerprint;
    IF NOT FOUND THEN
        SELECT i.* INTO row_intent FROM managed_source_mutation_intents i
          JOIN managed_source_mutation_preparations m USING(execution_id)
          WHERE m.fingerprint=NEW.fingerprint AND i.operation='INITIALIZE_REALTIME_EVENT';
        IF FOUND THEN
            SELECT * INTO row_preparation FROM managed_source_mutation_preparations
                WHERE fingerprint=NEW.fingerprint;
            IF row_preparation.index_observation_response IS NULL
                OR NEW.candidate_observation_sha256 IS DISTINCT FROM sha256(row_preparation.index_observation_response)
                OR NEW.invocation_id<>row_preparation.invocation_id
                OR NEW.response_sha256 IS DISTINCT FROM row_preparation.response_sha256
                OR NEW.data_count<>0
                OR NEW.data_sha256 IS DISTINCT FROM (
                    SELECT b.data_sha256 FROM managed_source_exact_closure_seals b
                    WHERE b.fingerprint=row_intent.base_membership_id AND b.data_count=0)
                OR EXISTS(SELECT 1 FROM managed_source_exact_closure_members m
                    WHERE m.fingerprint=NEW.fingerprint)
                OR NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations a
                    WHERE a.invocation_id=row_preparation.index_observation_invocation_id AND a.state='DRAINED'
                        AND a.response_sha256=NEW.candidate_observation_sha256 AND a.fingerprint=NEW.fingerprint)
                OR (SELECT count(*) FROM managed_source_mutation_outputs w
                    WHERE w.fingerprint=NEW.fingerprint AND w.state='VERIFIED')<>2
                OR NOT EXISTS (SELECT 1 FROM managed_source_mutation_outputs w
                    JOIN managed_source_exact_closure_receipts r ON r.fingerprint=w.fingerprint
                    WHERE w.fingerprint=NEW.fingerprint AND w.kind='MANIFEST'
                      AND w.state='VERIFIED' AND r.relative_path=w.relative_path AND r.provider=w.provider
                      AND r.scope_sha256=w.scope_sha256 AND r.object_key=w.object_key
                      AND r.version_id=w.version_id AND r.size_bytes=w.bytes AND r.content_sha256=w.sha256)
                OR NOT EXISTS (SELECT 1 FROM managed_source_mutation_outputs w
                    WHERE w.fingerprint=NEW.fingerprint AND w.kind='TRANSACTION' AND w.state='VERIFIED'
                      AND row_preparation.transaction_relative_path=w.relative_path
                      AND row_preparation.transaction_provider=w.provider
                      AND row_preparation.transaction_scope_sha256=w.scope_sha256
                      AND row_preparation.transaction_object_key=w.object_key
                      AND row_preparation.transaction_version_id=w.version_id
                      AND row_preparation.transaction_size=w.bytes AND row_preparation.transaction_sha256=w.sha256)
            THEN RAISE EXCEPTION 'Realtime initialization seal requires exactly its observed SDK metadata'; END IF;
            RETURN NEW;
        END IF;
        SELECT i.* INTO row_intent FROM managed_source_mutation_intents i
          JOIN managed_source_mutation_preparations m USING(execution_id)
          WHERE m.fingerprint=NEW.fingerprint AND i.operation IN ('CREATE_SCALAR_INDEX','CREATE_OFFICIAL_INDEX');
        IF FOUND THEN
            SELECT * INTO row_preparation FROM managed_source_mutation_preparations WHERE fingerprint=NEW.fingerprint;
            SELECT * INTO index_publication FROM managed_source_publications WHERE fingerprint=NEW.fingerprint;
            IF row_preparation.index_observation_response IS NULL
                OR NEW.candidate_observation_sha256 IS DISTINCT FROM sha256(row_preparation.index_observation_response)
                OR NEW.invocation_id<>row_preparation.invocation_id
                OR NEW.response_sha256 IS DISTINCT FROM row_preparation.response_sha256
                OR NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations a
                    WHERE a.invocation_id=row_preparation.index_observation_invocation_id AND a.state='DRAINED'
                      AND a.response_sha256=NEW.candidate_observation_sha256 AND a.fingerprint=NEW.fingerprint)
                OR EXISTS (SELECT 1 FROM managed_source_exact_closure_members b
                    WHERE b.fingerprint=row_intent.base_membership_id AND NOT EXISTS
                      (SELECT 1 FROM managed_source_exact_closure_members m WHERE m.fingerprint=NEW.fingerprint
                       AND m.relative_path=b.relative_path AND m.receipt_fingerprint=b.receipt_fingerprint))
                OR EXISTS (SELECT 1 FROM write_commit_reserved_objects w WHERE w.fingerprint=NEW.fingerprint
                    AND w.state<>'VERIFIED')
                OR EXISTS (SELECT 1 FROM write_commit_reserved_objects w WHERE w.fingerprint=NEW.fingerprint
                    AND starts_with(w.uri,index_publication.dataset_uri||'/'||lance_index_publication_prefix(NEW.fingerprint,row_intent.operation))
                    AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts r
                        JOIN managed_source_exact_closure_members m
                            ON m.receipt_fingerprint=r.fingerprint AND m.relative_path=r.relative_path
                        WHERE r.fingerprint=NEW.fingerprint AND m.fingerprint=NEW.fingerprint
                          AND r.relative_path=substring(w.uri FROM length(index_publication.dataset_uri)+2)
                          AND r.provider=w.provider AND r.scope_sha256=w.storage_scope AND r.object_key=w.object_key
                          AND r.version_id=w.object_version AND r.size_bytes=w.bytes
                          AND r.content_sha256=encode(w.sha256,'hex')))
                OR EXISTS (SELECT 1 FROM managed_source_exact_closure_members m WHERE m.fingerprint=NEW.fingerprint
                    AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members b
                        WHERE b.fingerprint=row_intent.base_membership_id AND b.relative_path=m.relative_path
                          AND b.receipt_fingerprint=m.receipt_fingerprint)
                    AND NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects w
                        WHERE w.fingerprint=NEW.fingerprint AND w.state='VERIFIED'
                          AND starts_with(w.uri,index_publication.dataset_uri||'/'||lance_index_publication_prefix(NEW.fingerprint,row_intent.operation))
                          AND m.receipt_fingerprint=NEW.fingerprint
                          AND m.relative_path=substring(w.uri FROM length(index_publication.dataset_uri)+2)))
                OR NEW.data_count<>(SELECT count(*) FROM managed_source_exact_closure_members
                    WHERE fingerprint=row_intent.base_membership_id)
                    +(SELECT count(*) FROM write_commit_reserved_objects w WHERE w.fingerprint=NEW.fingerprint
                        AND starts_with(w.uri,index_publication.dataset_uri||'/'||lance_index_publication_prefix(NEW.fingerprint,row_intent.operation)))
                OR NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects w
                    JOIN managed_source_exact_closure_receipts r ON r.fingerprint=w.fingerprint
                    WHERE w.fingerprint=NEW.fingerprint AND w.state='VERIFIED'
                      AND w.uri=index_publication.dataset_uri||'/'||index_publication.manifest_relative_path
                      AND r.relative_path=index_publication.manifest_relative_path AND r.provider=w.provider
                      AND r.scope_sha256=w.storage_scope AND r.object_key=w.object_key
                      AND r.version_id=w.object_version AND r.size_bytes=w.bytes
                      AND r.content_sha256=encode(w.sha256,'hex'))
                OR NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects w WHERE w.fingerprint=NEW.fingerprint
                    AND w.state='VERIFIED' AND w.uri=index_publication.dataset_uri||'/'||
                        lance_index_publication_transaction(NEW.fingerprint,index_publication.base_version,row_intent.operation)
                    AND row_preparation.transaction_relative_path=
                        lance_index_publication_transaction(NEW.fingerprint,index_publication.base_version,row_intent.operation)
                    AND row_preparation.transaction_provider=w.provider
                    AND row_preparation.transaction_scope_sha256=w.storage_scope
                    AND row_preparation.transaction_object_key=w.object_key
                    AND row_preparation.transaction_version_id=w.object_version
                    AND row_preparation.transaction_size=w.bytes
                    AND row_preparation.transaction_sha256=encode(w.sha256,'hex'))
            THEN RAISE EXCEPTION 'Index seal requires its original independently observed DATA and INDEX closure'; END IF;
            RETURN NEW;
        END IF;
        SELECT i.* INTO row_intent FROM managed_source_mutation_intents i
          JOIN managed_source_mutation_preparations m USING(execution_id)
          WHERE m.fingerprint=NEW.fingerprint AND i.operation='DELETE_ROWS';
        IF FOUND THEN
            SELECT * INTO row_preparation FROM managed_source_mutation_preparations
                WHERE fingerprint=NEW.fingerprint;
            IF row_preparation.row_observation_sha256 IS NULL
                OR NEW.candidate_observation_sha256 IS DISTINCT FROM row_preparation.row_observation_sha256
                OR NEW.invocation_id<>row_preparation.invocation_id
                OR NEW.response_sha256 IS DISTINCT FROM row_preparation.response_sha256
                OR NEW.data_count IS DISTINCT FROM row_preparation.row_observed_data_count
                OR NEW.data_sha256 IS DISTINCT FROM row_preparation.row_observed_data_sha256
                OR EXISTS(SELECT 1 FROM managed_source_exact_closure_members m
                    WHERE m.fingerprint=NEW.fingerprint
                      AND NOT EXISTS(SELECT 1 FROM managed_source_exact_closure_members b
                        WHERE b.fingerprint=row_intent.base_membership_id
                          AND b.relative_path=m.relative_path AND b.receipt_fingerprint=m.receipt_fingerprint))
            THEN RAISE EXCEPTION 'Row mutation seal requires its original independently observed inherited members';
            END IF;
        ELSIF NEW.candidate_observation_sha256 IS NOT NULL THEN
            RAISE EXCEPTION 'Candidate observation belongs only to an enrolled mutation or Blob stage';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    inherited_count := require_managed_lance_blob_parent(p);
    -- V191 independently proves the DRAINED invocation, manifest size/hash
    -- and complete read seal. V289 additionally joins the actual Blob stage.
    IF s.retirement_bytes IS NULL OR s.candidate_observation_bytes IS NULL
        OR NEW.invocation_id<>s.invocation_id
        OR NEW.response_sha256 IS DISTINCT FROM sha256(s.retirement_bytes)
        OR NEW.candidate_observation_sha256 IS DISTINCT FROM sha256(s.candidate_observation_bytes)
        OR (SELECT count(*) FROM managed_lance_blob_stage_members m
            WHERE m.fingerprint=s.fingerprint AND m.state='VERIFIED')<>s.member_count
        OR (SELECT count(*) FROM managed_source_objects o WHERE o.fingerprint=s.fingerprint)<>s.member_count
        OR NEW.data_count<>s.member_count-2+inherited_count OR NEW.data_count>256
        OR (SELECT coalesce(sum(r.size_bytes),0) FROM managed_source_exact_closure_members m
            JOIN managed_source_exact_closure_receipts r
                ON r.fingerprint=m.receipt_fingerprint AND r.relative_path=m.relative_path
            WHERE m.fingerprint=p.fingerprint)>268435456
        OR (p.base_version>0 AND (p.row_count>4096 OR p.row_count <=
            (SELECT b.row_count FROM managed_source_publications b WHERE b.fingerprint=p.inherited_membership)))
        OR EXISTS (SELECT 1 FROM managed_source_exact_closure_members prior_member
            LEFT JOIN managed_source_exact_closure_members actual
                ON actual.fingerprint=p.fingerprint AND actual.relative_path=prior_member.relative_path
            WHERE prior_member.fingerprint=p.inherited_membership
                AND actual.receipt_fingerprint IS DISTINCT FROM prior_member.receipt_fingerprint)
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
            LEFT JOIN managed_source_objects o USING(fingerprint,relative_path)
            WHERE m.fingerprint=s.fingerprint AND (o.relative_path IS NULL
                OR o.purpose<>'SOURCE' OR o.size_bytes<>m.bytes))
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
            LEFT JOIN managed_source_exact_closure_receipts r USING(fingerprint,relative_path)
            WHERE m.fingerprint=s.fingerprint AND m.role<>'TRANSACTION'
                AND (r.relative_path IS NULL OR r.provider<>m.provider OR r.scope_sha256<>m.scope_sha256
                    OR r.object_key<>m.object_key OR r.version_id<>m.version_id
                    OR r.size_bytes<>m.bytes OR r.content_sha256<>m.sha256))
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
            LEFT JOIN managed_source_exact_closure_members r USING(fingerprint,relative_path)
            WHERE m.fingerprint=s.fingerprint AND m.role IN ('DATA','MEDIA')
                AND (r.relative_path IS NULL OR r.receipt_fingerprint<>s.fingerprint))
    THEN
        RAISE EXCEPTION 'Managed Blob source seal requires the original retired and observed exact cohort';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION require_schema_mutation_adoption() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    m managed_source_mutation_preparations%ROWTYPE;
    i managed_source_mutation_intents%ROWTYPE;
BEGIN
    IF NEW.state<>'ACCEPTED' OR OLD.state='ACCEPTED' THEN RETURN NEW; END IF;
    SELECT * INTO m FROM managed_source_mutation_preparations WHERE fingerprint=NEW.fingerprint;
    IF NOT FOUND THEN
        IF EXISTS(SELECT 1 FROM managed_source_mutation_intents si
             WHERE si.execution_id=NEW.execution_id) THEN
            RAISE EXCEPTION 'Schema mutation lacks its original durable preparation';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO i FROM managed_source_mutation_intents WHERE execution_id=m.execution_id;
    IF m.transaction_relative_path IS NULL OR m.response_bytes IS NULL
        OR NEW.schema_sha256<>i.target_schema_sha256 OR NEW.payload<>i.target_payload
        OR NEW.row_count<>(CASE WHEN i.operation='DELETE_ROWS' THEN i.target_row_count ELSE i.row_count END)
        OR NEW.published_version<>i.target_version
        OR (i.operation='DELETE_ROWS' AND m.row_observation_sha256 IS NULL)
        OR (i.operation IN ('CREATE_SCALAR_INDEX','CREATE_OFFICIAL_INDEX','INITIALIZE_REALTIME_EVENT') AND m.index_observation_response IS NULL)
        OR NOT EXISTS(SELECT 1 FROM managed_source_exact_closure_seals s
            WHERE s.fingerprint=m.fingerprint AND s.invocation_id=m.invocation_id
                AND s.response_sha256=m.response_sha256
                AND s.candidate_observation_sha256 IS NOT DISTINCT FROM
                  CASE WHEN i.operation IN ('CREATE_SCALAR_INDEX','CREATE_OFFICIAL_INDEX','INITIALIZE_REALTIME_EVENT') THEN sha256(m.index_observation_response)
                       ELSE m.row_observation_sha256 END) THEN
        RAISE EXCEPTION 'Source mutation acceptance requires its exact joined candidate and adoption evidence';
    END IF;
    RETURN NEW;
END;
$$;
