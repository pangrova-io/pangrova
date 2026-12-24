-- Protocol 2 is an original managed Blob APPEND with an exact immutable extent pack.
-- Only its original intent distinguishes the protocol. No new table, per-leaf rows,
-- profile flags or historical rewrite; legacy protocol 1 retains its original seal.
ALTER TABLE managed_source_exact_closure_intents
    DROP CONSTRAINT managed_source_exact_closure_intents_protocol_check,
    ADD CHECK(protocol IN (1,2));
ALTER TABLE managed_source_exact_closure_seals
    ADD COLUMN data_bytes BIGINT CHECK(data_bytes>=0);
ALTER TABLE managed_lance_blob_stage_members
    DROP CONSTRAINT managed_lance_blob_stage_members_role_check,
    ADD CHECK(role IN ('MANIFEST','TRANSACTION','DATA','MEDIA','SEGMENT_MANIFEST','EXTENT_PACK'));

-- The existing head is the original publication CAS. SQL admits only its current
-- exact base, independently of the application-visible profile qualification.
CREATE FUNCTION require_managed_lance_blob_extent_live_base(p managed_source_publications)
    RETURNS void LANGUAGE plpgsql AS $$
BEGIN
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

-- Structural bound shared with the original typed extent descriptor. The
-- CASE avoids arithmetic on malformed, unbounded inputs before checking them.
CREATE FUNCTION managed_lance_blob_extent_rows(base_rows BIGINT, next_rows BIGINT)
    RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN base_rows BETWEEN 1 AND 4294967296
        AND next_rows BETWEEN 1 AND 4294967296 AND next_rows>base_rows
        THEN next_rows-base_rows<=4096 ELSE false END
$$;

-- A protocol-2 APPEND reads only the immediately accepted original parent and
-- its bounded stage evidence. Only the first legacy conversion reads the
-- complete bounded (<=256) V1 normalized membership. No historical traversal
-- or copied DATA/MEDIA member rows are needed for a later extent append.
CREATE FUNCTION managed_lance_blob_extent_parent_metrics(p managed_source_publications,
    OUT data_count BIGINT, OUT data_bytes BIGINT, OUT row_count BIGINT)
    RETURNS record LANGUAGE plpgsql AS $$
DECLARE parent RECORD;
        old_count BIGINT;
        old_bytes NUMERIC;
BEGIN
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


CREATE OR REPLACE FUNCTION require_managed_lance_blob_parent(p managed_source_publications) RETURNS BIGINT
    LANGUAGE plpgsql AS $$
DECLARE member_count BIGINT;
BEGIN
    IF EXISTS (SELECT 1 FROM managed_source_exact_closure_intents i
        WHERE i.fingerprint=p.fingerprint AND i.protocol=2) THEN
        SELECT metrics.data_count INTO member_count FROM managed_lance_blob_extent_parent_metrics(p) metrics;
        RETURN member_count;
    END IF;
    IF p.base_version=0 AND p.inherited_membership IS NULL THEN RETURN 0; END IF;
    IF p.base_version<=0 OR p.inherited_membership IS NULL THEN
        RAISE EXCEPTION 'Blob APPEND requires its original accepted parent';
    END IF;
    SELECT s.data_count INTO member_count FROM managed_source_publications b
        JOIN managed_lance_blob_stages stage USING(fingerprint)
        JOIN managed_source_exact_closure_seals s USING(fingerprint)
        JOIN managed_source_exact_closure_intents i USING(fingerprint)
        WHERE b.fingerprint=p.inherited_membership AND b.state='ACCEPTED'
            AND b.catalog_name=p.catalog_name AND b.catalog_incarnation=p.catalog_incarnation
            AND b.tenant_id=p.tenant_id AND b.table_id=p.table_id AND b.generation=p.generation
            AND b.dataset_uri=p.dataset_uri
            AND (starts_with(b.dataset_uri,'s3://') OR (
                starts_with(b.dataset_uri,'oss://') AND b.exact_receipt_protocol=3 AND p.exact_receipt_protocol=3
                AND b.exact_revision_scope_sha256=p.exact_revision_scope_sha256
                AND i.base_membership IS NOT DISTINCT FROM b.inherited_membership
                AND b.published_version=b.base_version+1 AND b.naming_scheme='V2'
                AND EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts r
                    WHERE r.fingerprint=b.fingerprint AND r.relative_path=b.manifest_relative_path
                        AND r.provider='OSS' AND r.scope_sha256=i.scope_sha256
                        AND r.size_bytes=b.manifest_size AND r.content_sha256=encode(b.manifest_sha256,'hex'))
                AND (SELECT count(*) FROM managed_source_exact_closure_members m
                    JOIN managed_source_exact_closure_receipts r
                        ON r.fingerprint=m.receipt_fingerprint AND r.relative_path=m.relative_path
                    WHERE m.fingerprint=b.fingerprint AND r.provider='OSS' AND r.scope_sha256=i.scope_sha256
                        AND (starts_with(m.relative_path,'data/') OR starts_with(m.relative_path,'_blobs/')))=s.data_count
                AND NOT EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
                    WHERE m.fingerprint=b.fingerprint AND (m.provider<>'OSS' OR m.scope_sha256<>i.scope_sha256))
                AND EXISTS (SELECT 1 FROM managed_source_prepare_invocations producer
                    JOIN managed_source_prepare_invocations observer
                        ON observer.invocation_id=stage.candidate_observer_invocation_id
                    WHERE producer.invocation_id=stage.invocation_id
                        AND producer.fingerprint=b.fingerprint AND observer.fingerprint=b.fingerprint
                        AND producer.execution_id=b.execution_id AND observer.execution_id=b.execution_id
                        AND producer.state='DRAINED' AND observer.state='DRAINED'
                        AND producer.response_sha256=sha256(stage.retirement_bytes)
                        AND observer.response_sha256=sha256(stage.candidate_observation_bytes)
                        AND observer.worker_endpoint=stage.candidate_observer_endpoint
                        AND observer.worker_endpoint<>producer.worker_endpoint)))
            AND b.published_version=p.base_version
            AND b.schema_sha256=p.schema_sha256 AND i.scope_sha256=p.exact_revision_scope_sha256
            AND b.row_count BETWEEN 1 AND 4095 AND s.data_count BETWEEN 1 AND 255
            AND stage.retirement_bytes IS NOT NULL AND stage.candidate_observation_bytes IS NOT NULL
            AND s.invocation_id=stage.invocation_id
            AND s.response_sha256=sha256(stage.retirement_bytes)
            AND s.candidate_observation_sha256=sha256(stage.candidate_observation_bytes)
            AND (SELECT count(*) FROM managed_lance_blob_stage_members m
                WHERE m.fingerprint=b.fingerprint AND m.state='VERIFIED')=stage.member_count;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Blob APPEND requires the original complete V289 evidence';
    END IF;
    RETURN member_count;
END;
$$;

CREATE OR REPLACE FUNCTION require_managed_source_exact_closure_intent() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    IF NOT FOUND OR p.state<>'PREPARING' OR
        p.exact_revision_scope_sha256 IS DISTINCT FROM NEW.scope_sha256 OR
        (p.inherited_membership IS NOT NULL AND p.inherited_membership IS DISTINCT FROM NEW.base_membership)
        OR EXISTS (SELECT 1 FROM managed_source_prepare_invocations i WHERE i.fingerprint=p.fingerprint)
        OR EXISTS (SELECT 1 FROM managed_source_objects o WHERE o.fingerprint=p.fingerprint)
        OR (p.base_version=0) IS DISTINCT FROM (NEW.base_membership IS NULL) THEN
        RAISE EXCEPTION 'Exact closure requires the original pre-issuance candidate';
    END IF;
    IF NEW.base_membership IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM managed_source_publications b
        JOIN managed_source_exact_closure_intents bi USING(fingerprint)
        JOIN managed_source_exact_closure_seals bs USING(fingerprint)
        WHERE b.fingerprint=NEW.base_membership AND b.state='ACCEPTED'
            AND b.catalog_name=p.catalog_name AND b.catalog_incarnation=p.catalog_incarnation
            AND b.tenant_id=p.tenant_id AND b.table_id=p.table_id AND b.generation=p.generation
            AND b.dataset_uri=p.dataset_uri AND b.published_version=p.base_version
            AND bi.scope_sha256=NEW.scope_sha256
    ) THEN RAISE EXCEPTION 'Exact closure requires original accepted base evidence'; END IF;
    IF NEW.protocol=2 THEN
        IF p.inherited_membership IS DISTINCT FROM NEW.base_membership THEN
            RAISE EXCEPTION 'Extent APPEND cannot replace its original accepted parent';
        END IF;
        PERFORM require_managed_lance_blob_extent_live_base(p);
        PERFORM managed_lance_blob_extent_parent_metrics(p);
    ELSIF EXISTS (SELECT 1 FROM managed_source_exact_closure_intents b
        WHERE b.fingerprint=NEW.base_membership AND b.protocol=2) THEN
        RAISE EXCEPTION 'Extent parent cannot be consumed by a legacy closure';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION require_managed_source_exact_closure_member() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    p := require_open_managed_source_exact_closure(NEW.fingerprint);
    IF EXISTS (SELECT 1 FROM managed_source_exact_closure_intents i
        WHERE i.fingerprint=p.fingerprint AND i.protocol=2) THEN
        RAISE EXCEPTION 'Extent closures retain no normalized member rows';
    END IF;
    IF NEW.receipt_fingerprint<>p.fingerprint AND NOT EXISTS (
        SELECT 1 FROM managed_source_exact_closure_intents i
        JOIN managed_source_exact_closure_members m ON m.fingerprint=i.base_membership
        WHERE i.fingerprint=p.fingerprint AND p.inherited_membership=i.base_membership
            AND m.relative_path=NEW.relative_path
            AND m.receipt_fingerprint=NEW.receipt_fingerprint
    ) THEN RAISE EXCEPTION 'Inherited dependency lacks its original accepted receipt'; END IF;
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

CREATE OR REPLACE FUNCTION require_managed_source_exact_closure_seal() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    p := require_open_managed_source_exact_closure(NEW.fingerprint);
    IF EXISTS (SELECT 1 FROM managed_source_exact_closure_intents i
        WHERE i.fingerprint=p.fingerprint AND i.protocol=2) THEN
        IF NEW.data_bytes IS NULL OR NEW.manifest_relative_path<>p.manifest_relative_path
            OR NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts r WHERE r.fingerprint=p.fingerprint
                AND r.relative_path=p.manifest_relative_path AND r.size_bytes=p.manifest_size
                AND r.content_sha256=encode(p.manifest_sha256,'hex'))
            OR EXISTS (SELECT 1 FROM managed_source_exact_closure_members m WHERE m.fingerprint=p.fingerprint)
            OR EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts r
                WHERE r.fingerprint=p.fingerprint AND NOT EXISTS (
                    SELECT 1 FROM managed_lance_blob_stage_members m
                    WHERE m.fingerprint=r.fingerprint AND m.relative_path=r.relative_path
                        AND m.role IN ('MANIFEST','DATA','MEDIA','EXTENT_PACK') AND m.state='VERIFIED'
                        AND m.provider=r.provider AND m.scope_sha256=r.scope_sha256
                        AND m.object_key=r.object_key AND m.version_id=r.version_id
                        AND m.bytes=r.size_bytes AND m.sha256=r.content_sha256))
            OR NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations i WHERE i.invocation_id=NEW.invocation_id
                AND i.fingerprint=p.fingerprint AND i.execution_id=p.execution_id AND i.state='DRAINED'
                AND i.response_sha256=NEW.response_sha256)
            OR EXISTS (SELECT 1 FROM managed_source_prepare_invocations i WHERE i.fingerprint=p.fingerprint
                AND i.state<>'DRAINED')
        THEN RAISE EXCEPTION 'Extent closure requires current exact registered receipts and original joined ACK'; END IF;
        RETURN NEW;
    END IF;
    IF NEW.data_bytes IS NOT NULL THEN RAISE EXCEPTION 'Legacy closure must not carry extent bytes'; END IF;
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

-- Opaque pack bytes are interpreted by the original qualified producer/observer,
-- not by SQL. The database binds that exact VERIFIED pack content digest to the
-- same original independent observation and enforces the bounded cumulative facts.
CREATE FUNCTION require_managed_lance_blob_extent_seal(p managed_source_publications,
    proposed managed_source_exact_closure_seals) RETURNS void LANGUAGE plpgsql AS $$
DECLARE s managed_lance_blob_stages%ROWTYPE;
        base RECORD;
        added_count BIGINT;
        added_bytes NUMERIC;
        pack_count BIGINT;
        pack_sha TEXT;
BEGIN
    PERFORM require_managed_lance_blob_extent_live_base(p);
    SELECT * INTO base FROM managed_lance_blob_extent_parent_metrics(p);
    SELECT * INTO s FROM managed_lance_blob_stages WHERE fingerprint=p.fingerprint;
    IF NOT FOUND THEN RAISE EXCEPTION 'Extent seal requires its original managed Blob stage'; END IF;
    SELECT count(*),coalesce(sum(bytes),0) INTO added_count,added_bytes
        FROM managed_lance_blob_stage_members WHERE fingerprint=p.fingerprint AND role IN ('DATA','MEDIA');
    SELECT count(*),min(sha256) INTO pack_count,pack_sha
        FROM managed_lance_blob_stage_members WHERE fingerprint=p.fingerprint AND role='EXTENT_PACK';
    IF p.naming_scheme IS DISTINCT FROM 'V2' OR NOT managed_lance_blob_extent_rows(base.row_count,p.row_count)
        OR added_count NOT BETWEEN 1 AND 256 OR added_bytes>268435456
        OR proposed.data_count<>base.data_count+added_count OR proposed.data_bytes IS NULL OR proposed.data_bytes<=0
        OR proposed.data_bytes::NUMERIC<>base.data_bytes::NUMERIC+added_bytes
        OR pack_count<>1 OR proposed.data_sha256 IS DISTINCT FROM pack_sha OR s.member_count<>added_count+3
        OR (SELECT count(*) FROM managed_lance_blob_stage_members m
            WHERE m.fingerprint=s.fingerprint AND m.role='MANIFEST')<>1
        OR (SELECT count(*) FROM managed_lance_blob_stage_members m
            WHERE m.fingerprint=s.fingerprint AND m.role='TRANSACTION')<>1
        OR (SELECT count(*) FROM managed_lance_blob_stage_members m
            WHERE m.fingerprint=s.fingerprint AND m.state='VERIFIED')<>s.member_count
        OR (SELECT count(*) FROM managed_source_objects o WHERE o.fingerprint=s.fingerprint)<>s.member_count
        OR (SELECT count(*) FROM managed_source_exact_closure_receipts r
            WHERE r.fingerprint=s.fingerprint)<>s.member_count-1
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
            LEFT JOIN managed_source_objects o USING(fingerprint,relative_path)
            WHERE m.fingerprint=s.fingerprint AND (o.relative_path IS NULL OR o.purpose<>'SOURCE'
                OR o.size_bytes<>m.bytes OR o.cleanup_id IS NOT NULL OR o.deleted_at IS NOT NULL))
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
            LEFT JOIN managed_source_exact_closure_receipts r USING(fingerprint,relative_path)
            WHERE m.fingerprint=s.fingerprint AND m.role<>'TRANSACTION'
                AND (r.relative_path IS NULL OR r.provider<>m.provider OR r.scope_sha256<>m.scope_sha256
                    OR r.object_key<>m.object_key OR r.version_id<>m.version_id
                    OR r.size_bytes<>m.bytes OR r.content_sha256<>m.sha256))
        OR s.retirement_bytes IS NULL OR s.candidate_observation_bytes IS NULL
        OR s.candidate_selection_sha256 IS NULL OR s.candidate_observer_invocation_id IS NULL
        OR proposed.invocation_id<>s.invocation_id
        OR proposed.response_sha256 IS DISTINCT FROM sha256(s.retirement_bytes)
        OR proposed.candidate_observation_sha256 IS DISTINCT FROM sha256(s.candidate_observation_bytes)
        OR NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations producer
            JOIN managed_source_prepare_invocations observer ON observer.invocation_id=s.candidate_observer_invocation_id
            WHERE producer.invocation_id=s.invocation_id
                AND producer.fingerprint=p.fingerprint AND observer.fingerprint=p.fingerprint
                AND producer.execution_id=p.execution_id AND observer.execution_id=p.execution_id
                AND producer.state='DRAINED' AND observer.state='DRAINED'
                AND producer.response_sha256=sha256(s.retirement_bytes)
                AND observer.response_sha256=sha256(s.candidate_observation_bytes)
                AND observer.worker_endpoint=s.candidate_observer_endpoint
                AND producer.worker_endpoint<>observer.worker_endpoint)
    THEN RAISE EXCEPTION 'Extent seal requires original independent packed receipt and bounded cumulative facts'; END IF;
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
    IF EXISTS (SELECT 1 FROM managed_source_exact_closure_intents i
        WHERE i.fingerprint=NEW.fingerprint AND i.protocol=2) THEN
        p := require_open_managed_source_exact_closure(NEW.fingerprint);
        PERFORM require_managed_lance_blob_extent_seal(p,NEW);
        RETURN NEW;
    END IF;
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

CREATE OR REPLACE FUNCTION require_managed_source_exact_closure_before_accept() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- A legacy caller without any enrollment also cannot accept an overwrite
    -- or append of a protocol-2 base. Its empty flat roster is not authority.
    IF NEW.state='ACCEPTED' AND OLD.state<>'ACCEPTED' THEN
        IF EXISTS (
            SELECT 1 FROM managed_source_publications b
            JOIN managed_source_exact_closure_intents i USING(fingerprint)
            WHERE b.state='ACCEPTED' AND b.catalog_name=NEW.catalog_name
                AND b.catalog_incarnation=NEW.catalog_incarnation AND b.tenant_id=NEW.tenant_id
                AND b.table_id=NEW.table_id AND b.generation=NEW.generation
                AND b.dataset_uri=NEW.dataset_uri AND b.published_version=NEW.base_version
                AND i.protocol=2)
            AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_intents i
                WHERE i.fingerprint=NEW.fingerprint AND i.protocol=2
                    AND i.base_membership IS NOT DISTINCT FROM NEW.inherited_membership)
        THEN RAISE EXCEPTION 'Extent parent cannot be accepted by a legacy consumer'; END IF;
        IF EXISTS (SELECT 1 FROM managed_source_exact_closure_intents i
            WHERE i.fingerprint=NEW.fingerprint AND i.protocol=2) THEN
            PERFORM require_managed_lance_blob_extent_live_base(NEW);
        END IF;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_intents i WHERE i.fingerprint=OLD.fingerprint)
        THEN RETURN NEW; END IF;
    IF OLD.state='ACCEPTED' AND NEW IS DISTINCT FROM OLD THEN
        RAISE EXCEPTION 'Original accepted exact source identity is immutable';
    END IF;
    IF EXISTS (SELECT 1 FROM managed_source_exact_closure_seals s WHERE s.fingerprint=OLD.fingerprint)
        AND (to_jsonb(NEW)-'state'-'payload') IS DISTINCT FROM (to_jsonb(OLD)-'state'-'payload') THEN
        RAISE EXCEPTION 'Sealed source closure identity cannot change';
    END IF;
    IF NEW.state='ACCEPTED' AND OLD.state<>'ACCEPTED'
        AND (OLD.state<>'PREPARED' OR
             NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_seals s WHERE s.fingerprint=NEW.fingerprint)
             OR EXISTS (SELECT 1 FROM managed_source_prepare_invocations i WHERE i.fingerprint=NEW.fingerprint
                 AND i.state<>'DRAINED')) THEN
        RAISE EXCEPTION 'Enrolled source cannot be accepted without complete original exact closure evidence';
    END IF;
    RETURN NEW;
END;
$$;

-- The old negative flat-member join is not absence proof once extent lineage
-- exists. Conservatively retain the original scoped lineage (including legacy
-- ancestors and uncertain candidates) until a positive current extent lifetime
-- proof is available. Unrelated all-legacy lineages keep the original V427 GC.
CREATE FUNCTION managed_lance_blob_has_extent_lineage(original TEXT) RETURNS boolean
LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT 1 FROM managed_source_publications prior
        JOIN managed_source_publications candidate
          ON candidate.catalog_name=prior.catalog_name AND candidate.catalog_incarnation=prior.catalog_incarnation
            AND candidate.tenant_id=prior.tenant_id AND candidate.table_id=prior.table_id
            AND candidate.generation=prior.generation AND candidate.dataset_uri=prior.dataset_uri
            AND candidate.exact_revision_scope_sha256=prior.exact_revision_scope_sha256
        JOIN managed_source_exact_closure_intents i ON i.fingerprint=candidate.fingerprint AND i.protocol=2
        WHERE prior.fingerprint=original)
$$;


CREATE OR REPLACE VIEW managed_lance_blob_expirable_members AS
SELECT t.fingerprint,m.ordinal,m.relative_path,m.provider,m.scope_sha256,m.object_key,m.version_id,
       m.bytes,m.sha256,m.role
FROM managed_lance_blob_retention t JOIN managed_lance_blob_stage_members m USING(fingerprint)
WHERE NOT managed_lance_blob_has_extent_lineage(t.fingerprint)
    AND m.state='VERIFIED' AND m.provider='S3' AND m.version_id IS NOT NULL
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
WHERE NOT managed_lance_blob_has_extent_lineage(p.fingerprint)
    AND NOT managed_lance_blob_has_extent_lineage(head.fingerprint)
    AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='LANCE'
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


CREATE OR REPLACE FUNCTION guard_managed_lance_blob_retirement() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF pg_trigger_depth()<2 OR NEW.retired_at IS NOT NULL OR NEW.confirmed_at IS NOT NULL
            OR NOT EXISTS (SELECT 1 FROM managed_source_publications p WHERE p.fingerprint=NEW.fingerprint
                AND p.state=NEW.terminal_state) THEN
            RAISE EXCEPTION 'Blob retention requires an original terminal transition';
        END IF;
        NEW.terminal_at:=clock_timestamp();
        RETURN NEW;
    END IF;
    IF TG_OP='UPDATE' AND (OLD.fingerprint,OLD.terminal_state,OLD.terminal_at)
            IS NOT DISTINCT FROM (NEW.fingerprint,NEW.terminal_state,NEW.terminal_at) THEN
        IF OLD.retired_at IS NULL AND NEW.retired_at IS NOT NULL AND NEW.confirmed_at IS NULL
            AND EXISTS (SELECT 1 FROM managed_lance_blob_retirable a WHERE a.fingerprint=NEW.fingerprint
                AND a.run_id=NEW.retirement_run AND a.dry_run='false') THEN
            RETURN NEW;
        END IF;
        IF OLD.retired_at IS NOT NULL AND OLD.confirmed_at IS NULL AND NEW.confirmed_at IS NOT NULL
            AND OLD.retirement_run=NEW.retirement_run AND OLD.retired_at=NEW.retired_at
            AND NOT managed_lance_blob_has_extent_lineage(NEW.fingerprint)
            AND EXISTS (SELECT 1 FROM managed_lance_blob_absences WHERE fingerprint=NEW.fingerprint)
            AND NOT EXISTS (SELECT 1 FROM managed_lance_blob_expirable_members m
                LEFT JOIN managed_lance_blob_absences a USING(fingerprint,ordinal)
                WHERE m.fingerprint=NEW.fingerprint AND a.ordinal IS NULL) THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'Blob retirement is irreversible and requires drained readers and exact absence';
END;
$$;
