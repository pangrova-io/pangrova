-- One content-addressed metadata sidecar per original Blob version. Existing
-- ordinal authority, provider receipt, immutable stage and retirement owners
-- are retained. No per-segment database relation, DATA membership or row-cap
-- change. Historical stages have zero such members and retain the old proof.
ALTER TABLE managed_lance_blob_stages
    DROP CONSTRAINT managed_lance_blob_stages_member_count_check,
    ADD CHECK(member_count BETWEEN 3 AND 259);
ALTER TABLE managed_lance_blob_stage_members
    DROP CONSTRAINT managed_lance_blob_stage_members_ordinal_check,
    ADD CHECK(ordinal BETWEEN 0 AND 258),
    DROP CONSTRAINT managed_lance_blob_stage_members_role_check,
    ADD CHECK(role IN ('MANIFEST','TRANSACTION','DATA','MEDIA','SEGMENT_MANIFEST'));

CREATE OR REPLACE FUNCTION guard_managed_lance_blob_member() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
        s managed_lance_blob_stages%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original managed Blob member is retained'; END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    PERFORM require_managed_lance_blob_parent(p);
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
            (NEW.relative_path<>'_pangrova/blob-segments/'||p.fingerprint||'/'||NEW.sha256||'.bin'
                OR NEW.bytes>1024 OR EXISTS (
                    SELECT 1 FROM managed_lance_blob_stage_members sibling
                    WHERE sibling.fingerprint=NEW.fingerprint AND sibling.role='SEGMENT_MANIFEST'
                        AND sibling.ordinal<>NEW.ordinal)))
        OR EXISTS (SELECT 1 FROM managed_source_exact_closure_members m
            WHERE m.fingerprint=p.inherited_membership AND m.relative_path=NEW.relative_path) THEN
        RAISE EXCEPTION 'Blob member must belong to the original sealed inventory';
    END IF;
    IF TG_OP='INSERT' THEN
        IF p.state<>'PREPARING' OR NEW.state<>'RESERVED' THEN
            RAISE EXCEPTION 'Blob member must be reserved before PUT';
        END IF;
    ELSIF (to_jsonb(OLD)-ARRAY['state','version_id']) IS DISTINCT FROM
            (to_jsonb(NEW)-ARRAY['state','version_id'])
        OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED' AND p.state='PREPARING')
            OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
            OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND OLD.version_id=NEW.version_id)) THEN
        RAISE EXCEPTION 'Invalid original Blob member progress';
    END IF;
    RETURN NEW;
END;
$$;

-- The same generic closure still refuses any unmatched receipt except the
-- one exact verified version-level Blob metadata member.
CREATE OR REPLACE FUNCTION require_managed_source_exact_closure_seal() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    p := require_open_managed_source_exact_closure(NEW.fingerprint);
    IF NEW.manifest_relative_path<>p.manifest_relative_path
        OR NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts r WHERE r.fingerprint=p.fingerprint
            AND r.relative_path=p.manifest_relative_path AND r.size_bytes=p.manifest_size
            AND r.content_sha256=encode(p.manifest_sha256,'hex'))
        OR NEW.data_count<>(SELECT count(*) FROM managed_source_exact_closure_members m
            WHERE m.fingerprint=p.fingerprint)
        OR (p.row_count>0 AND NEW.data_count=0)
        OR EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts r
            WHERE r.fingerprint=p.fingerprint AND r.relative_path<>p.manifest_relative_path
                AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members m
                    WHERE m.fingerprint=p.fingerprint AND m.relative_path=r.relative_path
                        AND m.receipt_fingerprint=r.fingerprint)
                AND NOT EXISTS (SELECT 1 FROM managed_lance_blob_stage_members sidecar
                    WHERE sidecar.fingerprint=r.fingerprint AND sidecar.relative_path=r.relative_path
                      AND sidecar.role='SEGMENT_MANIFEST' AND sidecar.state='VERIFIED'
                      AND sidecar.provider=r.provider AND sidecar.scope_sha256=r.scope_sha256
                      AND sidecar.object_key=r.object_key AND sidecar.version_id=r.version_id
                      AND sidecar.bytes=r.size_bytes AND sidecar.sha256=r.content_sha256))
        OR NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations i WHERE i.invocation_id=NEW.invocation_id
            AND i.fingerprint=p.fingerprint AND i.execution_id=p.execution_id AND i.state='DRAINED'
            AND i.response_sha256=NEW.response_sha256)
        OR EXISTS (SELECT 1 FROM managed_source_prepare_invocations i WHERE i.fingerprint=p.fingerprint
            AND i.state<>'DRAINED') THEN
        RAISE EXCEPTION 'Exact closure seal requires complete retained membership and original joined ACK';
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
        OR NEW.data_count<>s.member_count-2+inherited_count-(SELECT count(*)
            FROM managed_lance_blob_stage_members sidecar
            WHERE sidecar.fingerprint=s.fingerprint AND sidecar.role='SEGMENT_MANIFEST')
        OR NEW.data_count>256
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members sidecar
            JOIN managed_source_exact_closure_members data_member USING(fingerprint,relative_path)
            WHERE sidecar.fingerprint=s.fingerprint AND sidecar.role='SEGMENT_MANIFEST')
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

CREATE OR REPLACE VIEW managed_lance_blob_expirable_members AS
SELECT t.fingerprint,m.ordinal,m.relative_path,m.provider,m.scope_sha256,m.object_key,m.version_id,
       m.bytes,m.sha256,m.role
FROM managed_lance_blob_retention t JOIN managed_lance_blob_stage_members m USING(fingerprint)
WHERE m.state='VERIFIED' AND m.provider='S3' AND m.version_id IS NOT NULL
    AND (t.terminal_state='ABORTED' OR m.role IN ('MANIFEST','TRANSACTION','SEGMENT_MANIFEST'))
    AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members held
        WHERE held.receipt_fingerprint=m.fingerprint AND held.relative_path=m.relative_path
            AND held.fingerprint<>m.fingerprint)
    AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts other
        WHERE other.fingerprint<>m.fingerprint AND other.provider=m.provider
            AND other.scope_sha256=m.scope_sha256 AND other.object_key=m.object_key
            AND other.version_id=m.version_id);

CREATE OR REPLACE VIEW managed_lance_blob_retirable AS
SELECT t.fingerprint,head.fingerprint AS live_fingerprint,r.run_id,
       CASE WHEN p.state='ACCEPTED' THEN 2+(SELECT count(*)::integer
           FROM managed_lance_blob_stage_members sidecar
           WHERE sidecar.fingerprint=p.fingerprint AND sidecar.role='SEGMENT_MANIFEST')
           ELSE b.member_count END AS expected,
       lower(r.details->>'retention_arg3') AS dry_run
FROM managed_lance_blob_retention t
JOIN managed_source_publications p USING(fingerprint)
JOIN managed_lance_blob_stages b USING(fingerprint)
JOIN managed_source_prepare_invocations producer ON producer.invocation_id=b.invocation_id
JOIN managed_source_prepare_invocations observer ON observer.invocation_id=b.candidate_observer_invocation_id
JOIN managed_source_heads h ON h.catalog_name=p.catalog_name AND h.catalog_incarnation=p.catalog_incarnation
    AND h.tenant_id=p.tenant_id AND h.table_id=p.table_id AND h.generation=p.generation
    AND h.schema_name=p.schema_name AND h.table_name=p.table_name AND h.dataset_uri=p.dataset_uri
JOIN managed_source_publications head ON head.catalog_name=h.catalog_name
    AND head.catalog_incarnation=h.catalog_incarnation AND head.catalog_revision=p.catalog_revision
    AND head.tenant_id=h.tenant_id AND head.table_id=h.table_id AND head.generation=h.generation
    AND head.dataset_uri=h.dataset_uri AND head.published_version=h.visible_version AND head.state='ACCEPTED'
    AND head.exact_revision_scope_sha256=p.exact_revision_scope_sha256
JOIN managed_lance_blob_stages active ON active.fingerprint=head.fingerprint
JOIN table_control_registry z ON z.catalog_name=h.catalog_name AND z.schema_name=h.schema_name
    AND z.table_name=h.table_name AND z.format_table_uuid=h.table_id AND z.format_location=h.dataset_uri
    AND z.catalog_incarnation_id=h.catalog_incarnation AND z.catalog_revision=p.catalog_revision
JOIN table_control_name_reservation n ON n.table_id=z.table_id AND n.catalog_name=h.catalog_name
    AND n.schema_name=h.schema_name AND n.table_name=h.table_name
JOIN table_control_maintenance_run r ON r.table_id=z.table_id
JOIN distributed_lease l ON l.lease_key='table-maintenance:'||z.table_id::text
LEFT JOIN table_control_maintenance_policy policy ON policy.table_id=z.table_id
WHERE z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='LANCE'
    AND r.state='RUNNING' AND r.operation='EXPIRE_SNAPSHOTS' AND btrim(r.actor)<>''
    AND r.version_before=h.table_id||':'||h.visible_version::text||':'||h.revision::text
    AND r.details->>'maintenance_tenant'=h.tenant_id AND r.details->>'lease_holder'=l.holder_id
    AND r.details->>'lease_epoch'=l.epoch::text AND l.expires_at>clock_timestamp()
    AND r.details->>'retention_arg0'=h.schema_name||'.'||h.table_name
    AND (policy.table_id IS NULL OR policy.enabled_operations @> '["EXPIRE_SNAPSHOTS"]'::jsonb)
    AND (r.details->>'retention_arg1')::bigint>=coalesce(policy.retain_last,10)
    AND (r.details->>'retention_arg2')::bigint<=extract(epoch FROM clock_timestamp())*1000
        -1000::bigint*coalesce(policy.snapshot_retention_seconds,604800)
    AND extract(epoch FROM t.terminal_at)*1000<(r.details->>'retention_arg2')::bigint
    AND p.state=t.terminal_state AND t.confirmed_at IS NULL AND p.published_version=p.base_version+1
    AND p.exact_receipt_protocol=3 AND starts_with(p.dataset_uri,'s3://')
    AND (p.state='ABORTED' OR p.published_version<=h.visible_version-(r.details->>'retention_arg1')::bigint)
    AND NOT EXISTS (SELECT 1 FROM managed_source_publications pending
        WHERE pending.inherited_membership=p.fingerprint AND pending.state IN ('PREPARING','PREPARED'))
    AND producer.state='DRAINED' AND producer.fingerprint=p.fingerprint
    AND producer.execution_id=p.execution_id AND producer.response_sha256=sha256(b.retirement_bytes)
    AND observer.state='DRAINED' AND observer.fingerprint=p.fingerprint
    AND observer.execution_id=p.execution_id AND observer.worker_endpoint=b.candidate_observer_endpoint
    AND observer.worker_endpoint<>producer.worker_endpoint
    AND observer.response_sha256=sha256(b.candidate_observation_bytes)
    AND NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations unresolved
        WHERE unresolved.fingerprint=p.fingerprint AND unresolved.state<>'DRAINED')
    AND NOT EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=p.execution_id)
    AND NOT EXISTS (SELECT 1 FROM managed_source_retained_snapshot_pins pin
        WHERE pin.fingerprint=p.fingerprint AND pin.released_at IS NULL)
    AND NOT EXISTS (SELECT 1 FROM managed_source_task_read_roots root
        WHERE (root.fingerprint=p.fingerprint OR root.execution_id=p.execution_id)
            AND root.execution_drained_at IS NULL)
    AND b.member_count=(SELECT count(*) FROM managed_lance_blob_stage_members m
        WHERE m.fingerprint=p.fingerprint AND m.provider='S3' AND m.state='VERIFIED'
            AND m.scope_sha256=p.exact_revision_scope_sha256)
    AND (p.state='ABORTED' OR (EXISTS (
        SELECT 1 FROM managed_source_exact_closure_seals s WHERE s.fingerprint=p.fingerprint
            AND s.invocation_id=b.invocation_id AND s.response_sha256=producer.response_sha256
            AND s.candidate_observation_sha256=observer.response_sha256)
        AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members old
            WHERE old.fingerprint=p.fingerprint AND NOT EXISTS (
                SELECT 1 FROM managed_source_exact_closure_members live
                WHERE live.fingerprint=head.fingerprint AND live.relative_path=old.relative_path
                    AND live.receipt_fingerprint=old.receipt_fingerprint))))
    AND (SELECT count(*) FROM managed_lance_blob_expirable_members m WHERE m.fingerprint=p.fingerprint)
        =CASE WHEN p.state='ACCEPTED' THEN 2+(SELECT count(*)::integer
           FROM managed_lance_blob_stage_members sidecar
           WHERE sidecar.fingerprint=p.fingerprint AND sidecar.role='SEGMENT_MANIFEST')
           ELSE b.member_count END;
