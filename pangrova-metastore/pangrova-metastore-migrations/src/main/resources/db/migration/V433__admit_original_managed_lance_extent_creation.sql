-- Explicit original protocol-2 Blob CREATE on its reserved version-zero head.
-- No table, column, trigger, retention rule or earlier migration is rewritten.
-- The existing enrollment, stage and seal triggers call these same functions.
-- Parentless aborted pack reclamation stays fail-closed under V432.

CREATE OR REPLACE FUNCTION require_managed_lance_blob_extent_live_base(p managed_source_publications)
    RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    -- Genesis uses the original reserved, unpublished head. It cannot borrow
    -- any accepted snapshot or recreate an accepted table identity.
    IF p.base_version=0 THEN
        IF p.inherited_membership IS NOT NULL OR p.published_version IS DISTINCT FROM 1
            OR p.exact_receipt_protocol IS DISTINCT FROM 3 OR p.exact_revision_scope_sha256 IS NULL
            OR NOT (starts_with(p.dataset_uri,'s3://') OR starts_with(p.dataset_uri,'oss://'))
            OR NOT EXISTS (SELECT 1 FROM managed_source_heads h
                WHERE h.catalog_name=p.catalog_name AND h.catalog_incarnation=p.catalog_incarnation
                    AND h.tenant_id=p.tenant_id AND h.schema_name=p.schema_name AND h.table_name=p.table_name
                    AND h.table_id=p.table_id AND h.dataset_uri=p.dataset_uri AND h.generation=p.generation
                    AND h.visible_version=0 AND h.row_count=0 AND h.revision=p.base_revision
                    AND h.schema_sha256=p.schema_sha256)
            OR EXISTS (SELECT 1 FROM managed_source_publications accepted
                WHERE accepted.catalog_name=p.catalog_name AND accepted.catalog_incarnation=p.catalog_incarnation
                    AND accepted.tenant_id=p.tenant_id AND accepted.table_id=p.table_id
                    AND accepted.state='ACCEPTED')
        THEN RAISE EXCEPTION 'Extent CREATE requires its original empty unpublished source head CAS'; END IF;
        RETURN;
    END IF;
    IF p.base_version<=0 OR p.inherited_membership IS NULL OR p.exact_receipt_protocol IS DISTINCT FROM 3
        OR p.published_version-p.base_version<>1 OR NOT EXISTS (
            SELECT 1 FROM managed_source_heads h WHERE h.catalog_name=p.catalog_name
                AND h.catalog_incarnation=p.catalog_incarnation AND h.tenant_id=p.tenant_id
                AND h.schema_name=p.schema_name AND h.table_name=p.table_name AND h.table_id=p.table_id
                AND h.dataset_uri=p.dataset_uri AND h.generation=p.generation
                AND h.visible_version=p.base_version AND h.revision=p.base_revision
                AND h.schema_sha256=p.schema_sha256)
    THEN RAISE EXCEPTION 'Extent APPEND requires its original current accepted base CAS'; END IF;
END;
$$;

CREATE OR REPLACE FUNCTION managed_lance_blob_extent_rows(base_rows BIGINT, next_rows BIGINT)
    RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN base_rows BETWEEN 0 AND 4294967296
        AND next_rows BETWEEN 1 AND 4294967296 AND next_rows>base_rows
        THEN next_rows-base_rows<=4096 ELSE false END
$$;

CREATE OR REPLACE FUNCTION managed_lance_blob_extent_parent_metrics(p managed_source_publications,
    OUT data_count BIGINT, OUT data_bytes BIGINT, OUT row_count BIGINT)
    RETURNS record LANGUAGE plpgsql AS $$
DECLARE parent RECORD;
        old_count BIGINT;
        old_bytes NUMERIC;
BEGIN
    -- No accepted parent exists for genesis. This is a structural check,
    -- intentionally not a live-head check: after abort, original late ACK and
    -- exact verification still need their already-issued immutable owner.
    IF p.base_version=0 THEN
        IF p.inherited_membership IS NOT NULL OR p.published_version IS DISTINCT FROM 1
            OR p.exact_receipt_protocol IS DISTINCT FROM 3 OR p.exact_revision_scope_sha256 IS NULL
            OR NOT (starts_with(p.dataset_uri,'s3://') OR starts_with(p.dataset_uri,'oss://'))
        THEN RAISE EXCEPTION 'Extent CREATE must have no accepted parent'; END IF;
        data_count:=0;
        data_bytes:=0;
        row_count:=0;
        RETURN;
    END IF;
    IF p.base_version<=0 OR p.inherited_membership IS NULL OR p.exact_receipt_protocol IS DISTINCT FROM 3
        OR p.published_version-p.base_version<>1 THEN
        RAISE EXCEPTION 'Extent APPEND requires its original continuous accepted parent';
    END IF;
    SELECT b.*,i.protocol,s.data_count AS sealed_count,s.data_bytes AS sealed_bytes,
        s.data_sha256 AS sealed_sha,stage.member_count AS stage_count
    INTO parent FROM managed_source_publications b
        JOIN managed_source_exact_closure_intents i USING(fingerprint)
        JOIN managed_source_exact_closure_seals s USING(fingerprint)
        JOIN managed_lance_blob_stages stage USING(fingerprint)
    WHERE b.fingerprint=p.inherited_membership AND b.state='ACCEPTED'
        AND b.catalog_name=p.catalog_name AND b.catalog_incarnation=p.catalog_incarnation
        AND b.catalog_revision=p.catalog_revision AND b.tenant_id=p.tenant_id
        AND b.schema_name=p.schema_name AND b.table_name=p.table_name AND b.table_id=p.table_id
        AND b.dataset_uri=p.dataset_uri AND b.generation=p.generation AND b.schema_sha256=p.schema_sha256
        AND b.published_version=p.base_version AND b.published_version-b.base_version=1
        AND b.naming_scheme='V2' AND b.exact_receipt_protocol=3
        AND b.exact_revision_scope_sha256=p.exact_revision_scope_sha256
        AND i.scope_sha256=p.exact_revision_scope_sha256
        AND i.base_membership IS NOT DISTINCT FROM b.inherited_membership
        AND stage.retirement_bytes IS NOT NULL AND stage.candidate_observation_bytes IS NOT NULL
        AND s.invocation_id=stage.invocation_id AND s.response_sha256=sha256(stage.retirement_bytes)
        AND s.candidate_observation_sha256=sha256(stage.candidate_observation_bytes)
        AND NOT EXISTS (SELECT 1 FROM managed_lance_blob_retention retired
            WHERE retired.fingerprint=b.fingerprint AND retired.retired_at IS NOT NULL)
        AND EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts r
            WHERE r.fingerprint=b.fingerprint AND r.relative_path=b.manifest_relative_path
                AND r.provider=upper(split_part(b.dataset_uri,'://',1)) AND r.scope_sha256=i.scope_sha256
                AND r.size_bytes=b.manifest_size AND r.content_sha256=encode(b.manifest_sha256,'hex'))
        AND EXISTS (SELECT 1 FROM managed_source_prepare_invocations producer
            JOIN managed_source_prepare_invocations observer ON observer.invocation_id=stage.candidate_observer_invocation_id
            WHERE producer.invocation_id=stage.invocation_id
                AND producer.fingerprint=b.fingerprint AND observer.fingerprint=b.fingerprint
                AND producer.execution_id=b.execution_id AND observer.execution_id=b.execution_id
                AND producer.state='DRAINED' AND observer.state='DRAINED'
                AND producer.response_sha256=sha256(stage.retirement_bytes)
                AND observer.response_sha256=sha256(stage.candidate_observation_bytes)
                AND observer.worker_endpoint=stage.candidate_observer_endpoint
                AND observer.worker_endpoint<>producer.worker_endpoint)
        AND NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations unresolved
            WHERE unresolved.fingerprint=b.fingerprint AND unresolved.state<>'DRAINED')
        AND (SELECT count(*) FROM managed_lance_blob_stage_members member
            WHERE member.fingerprint=b.fingerprint AND member.state='VERIFIED'
                AND member.provider=upper(split_part(b.dataset_uri,'://',1))
                AND member.scope_sha256=i.scope_sha256)=stage.member_count;
    IF NOT FOUND OR parent.row_count IS NULL OR parent.row_count<=0 OR parent.row_count>4294967296 THEN
        RAISE EXCEPTION 'Extent APPEND requires the original accepted independently observed Blob parent';
    END IF;
    IF parent.protocol=1 THEN
        SELECT count(*),coalesce(sum(r.size_bytes),0) INTO old_count,old_bytes
            FROM managed_source_exact_closure_members member
            JOIN managed_source_exact_closure_receipts r
              ON r.fingerprint=member.receipt_fingerprint AND r.relative_path=member.relative_path
            WHERE member.fingerprint=parent.fingerprint
                AND r.provider=upper(split_part(parent.dataset_uri,'://',1))
                AND r.scope_sha256=parent.exact_revision_scope_sha256
                AND (starts_with(member.relative_path,'data/') OR starts_with(member.relative_path,'_blobs/'));
        IF parent.sealed_bytes IS NOT NULL OR parent.row_count>4096 OR parent.sealed_count NOT BETWEEN 1 AND 256
            OR old_count<>parent.sealed_count OR old_bytes>268435456 OR EXISTS (
                SELECT 1 FROM managed_source_exact_closure_members member WHERE member.fingerprint=parent.fingerprint
                AND NOT (starts_with(member.relative_path,'data/') OR starts_with(member.relative_path,'_blobs/')))
        THEN RAISE EXCEPTION 'Extent conversion requires the complete bounded original legacy members'; END IF;
        data_bytes:=old_bytes::BIGINT;
    ELSIF parent.protocol=2 THEN
        IF parent.sealed_bytes IS NULL OR parent.sealed_bytes<=0 OR parent.sealed_count NOT BETWEEN 1 AND 2097152
            OR EXISTS (SELECT 1 FROM managed_source_exact_closure_members member
                WHERE member.fingerprint=parent.fingerprint)
            OR NOT EXISTS (
                SELECT 1 FROM managed_lance_blob_stage_members pack
                JOIN managed_source_exact_closure_receipts r USING(fingerprint,relative_path)
                WHERE pack.fingerprint=parent.fingerprint AND pack.role='EXTENT_PACK' AND pack.state='VERIFIED'
                    AND pack.sha256=parent.sealed_sha AND pack.provider=r.provider AND pack.scope_sha256=r.scope_sha256
                    AND pack.object_key=r.object_key AND pack.version_id=r.version_id
                    AND pack.bytes=r.size_bytes AND pack.sha256=r.content_sha256)
        THEN RAISE EXCEPTION 'Extent APPEND requires its original exact accepted parent pack'; END IF;
        data_bytes:=parent.sealed_bytes;
    ELSE RAISE EXCEPTION 'Unsupported original Blob closure protocol';
    END IF;
    data_count:=parent.sealed_count;
    row_count:=parent.row_count;
END;
$$;
