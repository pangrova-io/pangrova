-- The original managed Blob stage reserves/PUTs/verifies its initial physical
-- prefix first, then freezes exactly one additional terminal extent-pack slot.
-- No new phase table, field, invocation or historical rewrite. The typed
-- application reconstructs and validates the exact initial/final opaque
-- inventories and joined receipts; SQL enforces the same original stage owner,
-- immutable prefix/count, ordering and the terminal verified pack barrier.

CREATE OR REPLACE FUNCTION guard_managed_lance_blob_stage() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
        closure_protocol SMALLINT;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original managed Blob stage is retained'; END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    PERFORM require_managed_lance_blob_parent(p);
    SELECT protocol INTO closure_protocol FROM managed_source_exact_closure_intents WHERE fingerprint=p.fingerprint;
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
            OR (closure_protocol=2 AND NEW.member_count>258)
            OR (to_jsonb(OLD)-ARRAY['inventory_bytes','member_count'])
                IS DISTINCT FROM (to_jsonb(NEW)-ARRAY['inventory_bytes','member_count']) THEN
            RAISE EXCEPTION 'Original managed Blob inventory is immutable';
        END IF;
    ELSIF closure_protocol=2 AND NEW.retirement_bytes IS NULL THEN
        -- The only second inventory freeze adds one terminal metadata slot after
        -- every initially declared original physical member has durably verified.
        -- The original typed producer validates the canonical opaque initial/final
        -- bytes and exact receipt digest. SQL retains the same immutable owner.
        IF OLD.retirement_bytes IS NOT NULL OR NEW.inventory_bytes IS NULL
            OR NEW.inventory_bytes=OLD.inventory_bytes OR NEW.member_count<>OLD.member_count+1
            OR (to_jsonb(OLD)-ARRAY['inventory_bytes','member_count'])
                IS DISTINCT FROM (to_jsonb(NEW)-ARRAY['inventory_bytes','member_count'])
            OR (SELECT count(*) FROM managed_lance_blob_stage_members m
                WHERE m.fingerprint=NEW.fingerprint AND m.state='VERIFIED'
                    AND m.role IN ('MANIFEST','TRANSACTION','DATA','MEDIA'))<>OLD.member_count
            OR (SELECT count(*) FROM managed_lance_blob_stage_members m
                WHERE m.fingerprint=NEW.fingerprint)<>OLD.member_count
        THEN RAISE EXCEPTION 'Extent final inventory requires the complete verified original prefix'; END IF;
    ELSE
        IF OLD.retirement_bytes IS NOT NULL OR NEW.retirement_bytes IS NULL
            OR (to_jsonb(OLD)-'retirement_bytes') IS DISTINCT FROM (to_jsonb(NEW)-'retirement_bytes')
            OR (SELECT count(*) FROM managed_lance_blob_stage_members m
                WHERE m.fingerprint=NEW.fingerprint AND m.state='VERIFIED')<>OLD.member_count THEN
            RAISE EXCEPTION 'Blob retirement requires every original verified member';
        END IF;
        IF closure_protocol=2 AND NOT EXISTS (
            SELECT 1 FROM managed_lance_blob_stage_members m
            WHERE m.fingerprint=NEW.fingerprint AND m.role='EXTENT_PACK'
                AND m.ordinal=OLD.member_count-1 AND m.state='VERIFIED') THEN
            RAISE EXCEPTION 'Extent retirement requires its terminal verified pack';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION guard_managed_lance_blob_member() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
        s managed_lance_blob_stages%ROWTYPE;
        closure_protocol SMALLINT;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original managed Blob member is retained'; END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    PERFORM require_managed_lance_blob_parent(p);
    SELECT protocol INTO closure_protocol FROM managed_source_exact_closure_intents
        WHERE fingerprint=NEW.fingerprint;
    SELECT * INTO s FROM managed_lance_blob_stages WHERE fingerprint=NEW.fingerprint;
    IF s.inventory_bytes IS NULL OR NEW.ordinal>=s.member_count
        OR NEW.scope_sha256<>p.exact_revision_scope_sha256
        OR NEW.provider<>upper(split_part(p.dataset_uri,'://',1))
        OR NEW.object_key<>regexp_replace(p.dataset_uri,'^[a-z0-9]+://[^/]+/','')||'/'||NEW.relative_path
        OR (NEW.role='MANIFEST' AND NEW.relative_path<>p.manifest_relative_path)
        OR (NEW.role='TRANSACTION' AND NEW.relative_path<>'_transactions/'||p.base_version::text||'-'||s.transaction_uuid::text||'.txn')
        OR (NEW.role='DATA' AND NOT starts_with(NEW.relative_path,'data/'))
        OR (NEW.role='MEDIA' AND NOT starts_with(NEW.relative_path,'_blobs/'))
        OR (NEW.role='SEGMENT_MANIFEST' AND
            (closure_protocol<>1 OR NEW.relative_path<>'_pangrova/blob-segments/'||p.fingerprint||'/'||NEW.sha256||'.bin'
                OR NEW.bytes>1024 OR EXISTS (
                    SELECT 1 FROM managed_lance_blob_stage_members sibling
                    WHERE sibling.fingerprint=NEW.fingerprint AND sibling.role='SEGMENT_MANIFEST'
                        AND sibling.ordinal<>NEW.ordinal)))
        OR (NEW.role='EXTENT_PACK' AND
            (closure_protocol<>2 OR NEW.relative_path<>'_pangrova/blob-extents/'||p.fingerprint||'/'||NEW.sha256||'.bin'
                OR NEW.bytes>1048576 OR EXISTS (
                    SELECT 1 FROM managed_lance_blob_stage_members sibling
                    WHERE sibling.fingerprint=NEW.fingerprint AND sibling.role='EXTENT_PACK'
                        AND sibling.ordinal<>NEW.ordinal)))
        OR EXISTS (SELECT 1 FROM managed_source_exact_closure_members m
            WHERE m.fingerprint=p.inherited_membership AND m.relative_path=NEW.relative_path) THEN
        RAISE EXCEPTION 'Blob member must belong to the original sealed inventory';
    END IF;
    IF TG_OP='INSERT' THEN
        IF p.state<>'PREPARING' OR NEW.state<>'RESERVED' THEN
            RAISE EXCEPTION 'Blob member must be reserved before PUT';
        END IF;
        IF closure_protocol=2 THEN
            IF NEW.role='EXTENT_PACK' THEN
                IF NEW.ordinal<>s.member_count-1 OR (SELECT count(*) FROM managed_lance_blob_stage_members m
                    WHERE m.fingerprint=NEW.fingerprint AND m.state='VERIFIED'
                        AND m.role IN ('MANIFEST','TRANSACTION','DATA','MEDIA'))<>s.member_count-1
                    OR (SELECT count(*) FROM managed_lance_blob_stage_members m
                        WHERE m.fingerprint=NEW.fingerprint)<>s.member_count-1 THEN
                    RAISE EXCEPTION 'Extent pack requires its terminal slot after the verified original prefix';
                END IF;
            ELSIF EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
                WHERE m.fingerprint=NEW.fingerprint AND m.state<>'RESERVED') THEN
                RAISE EXCEPTION 'Extent physical prefix must be reserved before its first PUT';
            END IF;
        END IF;
    ELSIF (to_jsonb(OLD)-ARRAY['state','version_id']) IS DISTINCT FROM
            (to_jsonb(NEW)-ARRAY['state','version_id'])
        OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED' AND p.state='PREPARING')
            OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
            OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND OLD.version_id=NEW.version_id)) THEN
        RAISE EXCEPTION 'Invalid original Blob member progress';
    END IF;
    IF TG_OP='UPDATE' AND closure_protocol=2 AND OLD.state='RESERVED' AND NEW.state='STARTED'
        AND (SELECT count(*) FROM managed_lance_blob_stage_members m
            WHERE m.fingerprint=NEW.fingerprint)<>s.member_count THEN
        RAISE EXCEPTION 'Extent PUT requires the complete reserved original inventory';
    END IF;
    RETURN NEW;
END;
$$;
