-- The same original managed Blob stage references its own independent observation
-- invocation in the existing preparation journal. Historical already-joined rows
-- remain immutable; no prior observation is manufactured or backfilled.
ALTER TABLE managed_lance_blob_stages
    ADD COLUMN candidate_observer_invocation_id TEXT UNIQUE REFERENCES managed_source_prepare_invocations(invocation_id),
    ADD CHECK(candidate_observer_invocation_id IS NULL OR candidate_observer_invocation_id<>invocation_id);

CREATE OR REPLACE FUNCTION guard_managed_lance_blob_stage() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original managed Blob stage is retained'; END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    PERFORM require_managed_lance_blob_parent(p);
    IF TG_OP='UPDATE' AND OLD.retirement_bytes IS NOT NULL THEN
        IF p.state<>'PREPARING' OR OLD.candidate_observation_bytes IS NOT NULL
            OR NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations i
                WHERE i.invocation_id=OLD.invocation_id AND i.fingerprint=p.fingerprint
                    AND i.execution_id=p.execution_id AND i.state='DRAINED'
                    AND i.response_sha256=sha256(OLD.retirement_bytes))
            OR (SELECT count(*) FROM managed_lance_blob_stage_members m
                WHERE m.fingerprint=NEW.fingerprint AND m.state='VERIFIED')<>OLD.member_count THEN
            RAISE EXCEPTION 'Blob observation requires its original verified retired stage';
        END IF;
        -- Bind the independent observer exactly once, before its first dispatch.
        IF OLD.candidate_observer_invocation_id IS NULL
            AND NEW.candidate_observer_invocation_id IS NOT NULL
            AND NEW.candidate_observation_bytes IS NULL THEN
            IF NEW.candidate_observer_invocation_id=OLD.invocation_id
                OR (to_jsonb(OLD)-'candidate_observer_invocation_id')
                    IS DISTINCT FROM (to_jsonb(NEW)-'candidate_observer_invocation_id')
                OR NOT EXISTS (
                    SELECT 1 FROM managed_source_prepare_invocations observer
                    JOIN managed_source_prepare_invocations producer ON producer.invocation_id=OLD.invocation_id
                    WHERE observer.invocation_id=NEW.candidate_observer_invocation_id
                        AND observer.fingerprint=p.fingerprint AND observer.execution_id=p.execution_id
                        AND observer.page_index=0 AND observer.after_path='' AND observer.state='ISSUED'
                        AND observer.worker_endpoint<>producer.worker_endpoint) THEN
                RAISE EXCEPTION 'Blob candidate requires its independent original observation issuance';
            END IF;
            RETURN NEW;
        END IF;
        -- A newly observed row needs its own actual joined response, not the producer's retirement.
        IF OLD.candidate_observer_invocation_id IS NULL OR NEW.candidate_observation_bytes IS NULL
            OR NEW.candidate_selection_sha256 IS NULL OR NEW.candidate_observer_endpoint IS NULL
            OR (to_jsonb(OLD)-ARRAY['candidate_observation_bytes','candidate_selection_sha256',
                                    'candidate_observer_endpoint'])
                IS DISTINCT FROM
               (to_jsonb(NEW)-ARRAY['candidate_observation_bytes','candidate_selection_sha256',
                                    'candidate_observer_endpoint'])
            OR NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations o
                WHERE o.invocation_id=OLD.candidate_observer_invocation_id
                    AND o.fingerprint=p.fingerprint AND o.execution_id=p.execution_id
                    AND o.worker_endpoint=NEW.candidate_observer_endpoint AND o.state='DRAINED'
                    AND o.response_sha256=sha256(NEW.candidate_observation_bytes)) THEN
            RAISE EXCEPTION 'Blob candidate observation requires its independent original joined response';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.candidate_observation_bytes IS NOT NULL OR NEW.candidate_selection_sha256 IS NOT NULL
        OR NEW.candidate_observer_endpoint IS NOT NULL OR NEW.candidate_observer_invocation_id IS NOT NULL THEN
        RAISE EXCEPTION 'Blob candidate observation requires the original retirement first';
    END IF;
    IF p.state<>'PREPARING'
        OR NOT EXISTS(SELECT 1 FROM managed_source_prepare_invocations i
            WHERE i.invocation_id=NEW.invocation_id AND i.fingerprint=p.fingerprint
                AND i.execution_id=p.execution_id AND i.page_index=0 AND i.after_path=''
                AND i.state='ISSUED') THEN
        RAISE EXCEPTION 'Blob stage requires its original managed write issuance';
    END IF;
    IF TG_OP='INSERT' THEN
        IF NEW.inventory_bytes IS NOT NULL OR NEW.retirement_bytes IS NOT NULL OR EXISTS (
            SELECT 1 FROM managed_source_prepare_invocations i
            WHERE i.fingerprint=NEW.fingerprint AND i.invocation_id<>NEW.invocation_id)
            OR EXISTS (SELECT 1 FROM managed_source_objects o WHERE o.fingerprint=NEW.fingerprint)
            THEN RAISE EXCEPTION 'Blob stage requires the original pre-output managed write'; END IF;
    ELSIF OLD.inventory_bytes IS NULL THEN
        IF NEW.inventory_bytes IS NULL OR NEW.retirement_bytes IS NOT NULL
            OR (to_jsonb(OLD)-ARRAY['inventory_bytes','member_count'])
                IS DISTINCT FROM (to_jsonb(NEW)-ARRAY['inventory_bytes','member_count']) THEN
            RAISE EXCEPTION 'Original managed Blob inventory is immutable';
        END IF;
    ELSE
        IF OLD.retirement_bytes IS NOT NULL OR NEW.retirement_bytes IS NULL
            OR (to_jsonb(OLD)-'retirement_bytes') IS DISTINCT FROM (to_jsonb(NEW)-'retirement_bytes')
            OR (SELECT count(*) FROM managed_lance_blob_stage_members m
                WHERE m.fingerprint=NEW.fingerprint AND m.state='VERIFIED')<>OLD.member_count THEN
            RAISE EXCEPTION 'Blob retirement requires every original verified member';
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
