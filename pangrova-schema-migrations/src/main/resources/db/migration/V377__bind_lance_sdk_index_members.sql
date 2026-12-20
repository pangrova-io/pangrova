-- A scalar BTree may have several physical segment IDs chosen by the SDK.
-- Project the closed paths of the byte-for-byte joined response in the same
-- transaction. The projection cannot be attached after the fact or replaced.
ALTER TABLE managed_source_mutation_preparations ADD COLUMN sdk_index_members JSONB;

CREATE FUNCTION require_lance_sdk_index_members(owner_id TEXT, members JSONB) RETURNS void
LANGUAGE plpgsql IMMUTABLE STRICT AS $$
DECLARE member RECORD; physical TEXT; total BIGINT:=0; files INTEGER:=0;
    segments TEXT[]:=ARRAY[]::TEXT[]; extent BIGINT;
BEGIN
    IF jsonb_typeof(members)<>'object' THEN RAISE EXCEPTION 'Invalid SDK segment roster'; END IF;
    FOR member IN SELECT key,value FROM jsonb_each(members) LOOP
        physical:=split_part(member.key,'/',2);
        IF member.key!~'^_indices/[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}/[A-Za-z0-9_.=-]+[.]lance$'
            OR physical IN ('00000000-0000-0000-0000-000000000000',
                lance_scalar_index_uuid(owner_id,'pangrova-lance-scalar-index-uuid-v1')::TEXT,
                lance_scalar_index_uuid(owner_id,'pangrova-lance-scalar-index-transaction-v1')::TEXT)
            OR jsonb_typeof(member.value->'bytes') IS DISTINCT FROM 'number'
            OR COALESCE(member.value->>'bytes','')!~'^[1-9][0-9]{0,7}$'
            OR jsonb_typeof(member.value->'sha256') IS DISTINCT FROM 'string'
            OR COALESCE(member.value->>'sha256','')!~'^[0-9a-f]{64}$'
            OR (member.value-'bytes'-'sha256')<>'{}'::jsonb THEN
            RAISE EXCEPTION 'Invalid SDK segment member';
        END IF;
        IF NOT physical=ANY(segments) THEN segments:=array_append(segments,physical); END IF;
        extent:=(member.value->>'bytes')::BIGINT;
        files:=files+1;
        total:=total+extent;
        IF files>256 OR total>67108864 THEN RAISE EXCEPTION 'SDK segment roster exceeds its grant'; END IF;
    END LOOP;
    IF cardinality(segments) NOT BETWEEN 2 AND 64 THEN
        RAISE EXCEPTION 'SDK segment roster requires the original bounded physical IDs';
    END IF;
END $$;

-- Only the original single-directory form uses a derived prefix. SDK IDs
-- never grant access to another file, even in an already selected segment.
CREATE FUNCTION lance_index_member_path(owner_id TEXT, operation TEXT, members JSONB, relative_path TEXT)
RETURNS BOOLEAN LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN members IS NULL THEN
            starts_with(relative_path,lance_index_publication_prefix(owner_id,operation))
        ELSE operation='CREATE_SCALAR_INDEX' AND members ? relative_path END
$$;

CREATE OR REPLACE FUNCTION verify_managed_source_schema_mutation_preparation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    p managed_source_publications%ROWTYPE;
    i managed_source_mutation_intents%ROWTYPE;
    issued managed_source_prepare_invocations%ROWTYPE;
    observed managed_source_prepare_invocations%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original source mutation evidence is immutable'; END IF;
    IF TG_OP='UPDATE' THEN
        IF OLD.response_bytes IS NOT NULL AND OLD.sdk_index_members IS DISTINCT FROM NEW.sdk_index_members THEN
            RAISE EXCEPTION 'SDK segment roster is immutable after the original join';
        END IF;
        IF (to_jsonb(NEW)-ARRAY['response_bytes','response_sha256','sdk_index_members','transaction_relative_path',
                'transaction_provider','transaction_scope_sha256','transaction_object_key','transaction_version_id',
                'transaction_size','transaction_sha256','row_observation_request','row_observation_response',
                'row_observation_sha256','row_observed_data_count','row_observed_data_sha256',
                'index_observation_invocation_id','index_observation_request','index_observation_response'])
              IS DISTINCT FROM
           (to_jsonb(OLD)-ARRAY['response_bytes','response_sha256','sdk_index_members','transaction_relative_path',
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
    IF NEW.sdk_index_members IS NOT NULL THEN
        IF i.operation<>'CREATE_SCALAR_INDEX' OR NEW.response_bytes IS NULL THEN
            RAISE EXCEPTION 'SDK segment roster requires the original joined scalar response';
        END IF;
        IF OLD.response_bytes IS NULL THEN
            PERFORM require_lance_sdk_index_members(NEW.fingerprint,NEW.sdk_index_members);
        END IF;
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
                AND lance_index_member_path(p.fingerprint,i.operation,NEW.sdk_index_members,
                    substring(w.uri FROM length(p.dataset_uri)+2)))
            OR EXISTS (SELECT 1 FROM jsonb_each(NEW.sdk_index_members) member
                WHERE NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects w
                    WHERE w.fingerprint=p.fingerprint AND w.state='VERIFIED'
                      AND w.uri=p.dataset_uri||'/'||member.key
                      AND member.value=jsonb_build_object('bytes',w.bytes,'sha256',encode(w.sha256,'hex'))))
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
        OR (s).provider<>'S3' OR (s).object_key<>regexp_replace((s).uri,'^s3://[^/]+/','')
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
                    AND lance_index_member_path(NEW.fingerprint,row_intent.operation,row_preparation.sdk_index_members,
                              substring(w.uri FROM length(index_publication.dataset_uri)+2))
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
                          AND lance_index_member_path(NEW.fingerprint,row_intent.operation,row_preparation.sdk_index_members,
                              substring(w.uri FROM length(index_publication.dataset_uri)+2))
                          AND m.receipt_fingerprint=NEW.fingerprint
                          AND m.relative_path=substring(w.uri FROM length(index_publication.dataset_uri)+2)))
                OR NEW.data_count<>(SELECT count(*) FROM managed_source_exact_closure_members
                    WHERE fingerprint=row_intent.base_membership_id)
                    +(SELECT count(*) FROM write_commit_reserved_objects w WHERE w.fingerprint=NEW.fingerprint
                        AND lance_index_member_path(NEW.fingerprint,row_intent.operation,row_preparation.sdk_index_members,
                              substring(w.uri FROM length(index_publication.dataset_uri)+2)))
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
        OR (s.candidate_observer_invocation_id IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM managed_source_prepare_invocations o
            WHERE o.invocation_id=s.candidate_observer_invocation_id
                AND o.fingerprint=p.fingerprint AND o.execution_id=p.execution_id
                AND o.worker_endpoint=s.candidate_observer_endpoint AND o.state='DRAINED'
                AND o.response_sha256=sha256(s.candidate_observation_bytes)))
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

CREATE OR REPLACE FUNCTION require_verified_schema_mutation_outputs() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    mutation TEXT;
    members JSONB;
BEGIN
    IF NEW.state<>'ACCEPTED' OR OLD.state='ACCEPTED' THEN RETURN NEW; END IF;
    SELECT i.operation,m.sdk_index_members INTO mutation,members FROM managed_source_mutation_preparations m
      JOIN managed_source_mutation_intents i USING(execution_id)
      WHERE m.fingerprint=NEW.fingerprint AND m.execution_id=NEW.execution_id;
    IF mutation IN ('CREATE_SCALAR_INDEX','CREATE_OFFICIAL_INDEX') THEN
        -- The immutable seal validates the complete inherited and added member set.
        -- Require its independent observation and both exact control objects here.
        IF EXISTS (SELECT 1 FROM write_commit_reserved_objects w
                WHERE w.fingerprint=NEW.fingerprint AND w.state<>'VERIFIED')
            OR NOT EXISTS (
                SELECT 1 FROM managed_source_mutation_preparations m
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                JOIN managed_source_prepare_invocations a
                  ON a.invocation_id=m.index_observation_invocation_id AND a.fingerprint=m.fingerprint
                WHERE m.fingerprint=NEW.fingerprint AND s.invocation_id=m.invocation_id
                  AND s.response_sha256=m.response_sha256 AND a.state='DRAINED'
                  AND s.candidate_observation_sha256=sha256(m.index_observation_response)
                  AND a.response_sha256=s.candidate_observation_sha256)
            OR NOT EXISTS (
                SELECT 1 FROM write_commit_reserved_objects w
                JOIN managed_source_exact_closure_members c ON c.fingerprint=w.fingerprint
                  AND c.receipt_fingerprint=w.fingerprint AND w.uri=NEW.dataset_uri||'/'||c.relative_path
                WHERE w.fingerprint=NEW.fingerprint AND w.state='VERIFIED'
                  AND lance_index_member_path(NEW.fingerprint,mutation,members,c.relative_path))
            OR NOT EXISTS (
                SELECT 1 FROM write_commit_reserved_objects w
                JOIN managed_source_exact_closure_receipts r USING(fingerprint)
                WHERE w.fingerprint=NEW.fingerprint AND w.state='VERIFIED'
                  AND r.relative_path=NEW.manifest_relative_path AND w.uri=NEW.dataset_uri||'/'||r.relative_path
                  AND w.sha256=NEW.manifest_sha256
                  AND (r.provider,r.scope_sha256,r.object_key,r.version_id,r.size_bytes,r.content_sha256)
                    =(w.provider,w.storage_scope,w.object_key,w.object_version,w.bytes,encode(w.sha256,'hex')))
            OR NOT EXISTS (
                SELECT 1 FROM write_commit_reserved_objects w
                JOIN managed_source_mutation_preparations m USING(fingerprint)
                WHERE w.fingerprint=NEW.fingerprint AND w.state='VERIFIED'
                  AND m.transaction_relative_path=lance_index_publication_transaction(
                      NEW.fingerprint,NEW.base_version,mutation)
                  AND w.uri=NEW.dataset_uri||'/'||m.transaction_relative_path
                  AND (m.transaction_provider,m.transaction_scope_sha256,m.transaction_object_key,
                       m.transaction_version_id,m.transaction_size,m.transaction_sha256)
                    =(w.provider,w.storage_scope,w.object_key,w.object_version,w.bytes,encode(w.sha256,'hex'))) THEN
            RAISE EXCEPTION 'Index acceptance requires its independently observed seal and verified original outputs';
        END IF;
        RETURN NEW;
    END IF;
    IF EXISTS(SELECT 1 FROM managed_source_mutation_preparations m WHERE m.fingerprint=NEW.fingerprint)
        AND (NOT EXISTS (
            SELECT 1 FROM managed_source_mutation_outputs o
            JOIN managed_source_exact_closure_receipts r
              ON r.fingerprint=o.fingerprint AND r.relative_path=o.relative_path
            WHERE o.fingerprint=NEW.fingerprint AND o.state='VERIFIED' AND o.kind='MANIFEST'
              AND (r.provider,r.scope_sha256,r.object_key,r.version_id,r.size_bytes,r.content_sha256)
                  = (o.provider,o.scope_sha256,o.object_key,o.version_id,o.bytes,o.sha256))
          OR NOT EXISTS (
            SELECT 1 FROM managed_source_mutation_outputs o
            JOIN managed_source_mutation_preparations m USING(fingerprint)
            WHERE o.fingerprint=NEW.fingerprint AND o.state='VERIFIED' AND o.kind='TRANSACTION'
              AND (m.transaction_relative_path,m.transaction_provider,m.transaction_scope_sha256,
                   m.transaction_object_key,m.transaction_version_id,m.transaction_size,m.transaction_sha256)
                  = (o.relative_path,o.provider,o.scope_sha256,o.object_key,o.version_id,o.bytes,o.sha256))) THEN
        RAISE EXCEPTION 'Mutation acceptance requires both original verified output reservations';
    END IF;
    RETURN NEW;
END;
$$;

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
                    AND EXISTS (SELECT 1 FROM %1$I.managed_source_publications b WHERE b.fingerprint=p.inherited_membership
                        AND %1$I.ordinary_direct_btree_parent(b))
                    AND EXISTS (SELECT 1 FROM %1$I.managed_source_mutation_preparations m
                        WHERE m.fingerprint=p.inherited_membership AND %1$I.lance_index_member_path(
                            m.fingerprint,'CREATE_SCALAR_INDEX',m.sdk_index_members,parent.relative_path)))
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
