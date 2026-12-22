-- One bounded generation on the existing publication, invocation and closure
-- owners. Neither ordinary compaction nor mutation intents can claim this lane.
CREATE TABLE managed_realtime_merge_plans (
    fingerprint TEXT PRIMARY KEY REFERENCES managed_source_publications(fingerprint),
    commit_fingerprint TEXT NOT NULL REFERENCES write_commit_receipts(commit_fingerprint),
    stage_sha256 TEXT NOT NULL CHECK(stage_sha256 ~ '^[0-9a-f]{64}$'),
    plan_sha256 BYTEA NOT NULL CHECK(octet_length(plan_sha256)=32),
    transaction_uuid UUID NOT NULL,
    authorization_scope BYTEA NOT NULL CHECK(octet_length(authorization_scope) BETWEEN 1 AND 1048576),
    target_payload BYTEA NOT NULL CHECK(octet_length(target_payload) BETWEEN 1 AND 4194304)
);

CREATE INDEX realtime_merge_base_receipts ON write_commit_receipts(realtime_merge_base)
    WHERE realtime_merge_base IS NOT NULL;

CREATE FUNCTION require_first_realtime_generation(plan managed_realtime_merge_plans)
    RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    total BIGINT;
    membership TEXT;
BEGIN
    -- V370 acquires a share lock on this very head before admitting any
    -- additional committed event batch. Lock first and recheck the full tail
    -- afterwards. Other streams on the same membership count as well.
    SELECT b.fingerprint INTO membership
    FROM managed_source_publications p
    JOIN managed_source_publications b ON b.fingerprint=p.inherited_membership
    JOIN managed_source_heads h ON (h.tenant_id,h.catalog_name,h.catalog_incarnation,h.schema_name,h.table_name,
        h.table_id,h.generation,h.dataset_uri,h.visible_version,h.revision,h.schema_sha256)
        =(p.tenant_id,p.catalog_name,p.catalog_incarnation,p.schema_name,p.table_name,
          p.table_id,p.generation,p.dataset_uri,p.base_version,p.base_revision,p.schema_sha256)
    WHERE p.fingerprint=plan.fingerprint AND p.state IN ('PREPARING','PREPARED')
      AND p.base_version=2 AND p.published_version=3 AND NOT p.realtime_initialization
      AND p.exact_receipt_protocol=3 AND p.dataset_uri LIKE 's3://%' AND h.row_count=0
      AND b.realtime_initialization AND b.state='ACCEPTED' AND b.published_version=2
      AND b.row_count=0 AND b.payload=h.payload AND b.payload<>plan.target_payload
      AND (b.tenant_id,b.catalog_name,b.catalog_incarnation,b.schema_name,b.table_name,b.table_id,
           b.generation,b.dataset_uri,b.schema_sha256,b.exact_revision_scope_sha256)
         =(p.tenant_id,p.catalog_name,p.catalog_incarnation,p.schema_name,p.table_name,p.table_id,
           p.generation,p.dataset_uri,p.schema_sha256,p.exact_revision_scope_sha256)
      AND NOT EXISTS(SELECT 1 FROM managed_source_mutation_intents i WHERE i.execution_id=p.execution_id)
    FOR UPDATE OF h,p;
    IF NOT FOUND THEN RAISE EXCEPTION 'Realtime merge requires the current exact empty initialized base'; END IF;
    SELECT c.realtime_merge_rows INTO total FROM write_commit_receipts c
    JOIN write_commit_reserved_objects s ON s.execution_id=c.query_id AND s.realtime_event_slot IS NOT NULL
    WHERE c.commit_fingerprint=plan.commit_fingerprint AND c.realtime_merge_base=membership
      AND c.state='COMMITTED' AND c.write_mode='CDC_EVENT_APPEND' AND c.base_snapshot_id=2
      AND c.realtime_merge_predecessor IS NULL AND c.realtime_merge_stages=1
      AND c.realtime_merge_rows BETWEEN 1 AND 10000 AND c.realtime_merge_bytes=s.bytes
      AND s.state='VERIFIED' AND s.realtime_event_terminal->>'stageSha256'=plan.stage_sha256
      AND realtime_event_terminal_cohort(c.query_id,c.commit_fingerprint,c.base_snapshot_id,
          c.cdc_event_time_evidence,NULL)
      AND NOT EXISTS(SELECT 1 FROM write_commit_receipts t
          WHERE t.realtime_merge_base=membership AND t.commit_fingerprint<>c.commit_fingerprint)
    FOR SHARE OF c,s;
    IF NOT FOUND THEN RAISE EXCEPTION 'Realtime merge input has changed or does not cover its full generation'; END IF;
    RETURN total;
END $$;

CREATE FUNCTION guard_realtime_merge_plan() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN RAISE EXCEPTION 'Realtime merge plan is immutable'; END IF;
    PERFORM require_first_realtime_generation(NEW);
    IF EXISTS(SELECT 1 FROM managed_realtime_merge_plans prior
        JOIN managed_source_publications p USING(fingerprint)
        WHERE prior.commit_fingerprint=NEW.commit_fingerprint AND p.state<>'ABORTED') THEN
        RAISE EXCEPTION 'Realtime generation already belongs to another publication';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_realtime_merge_plan BEFORE INSERT OR UPDATE OR DELETE ON managed_realtime_merge_plans
    FOR EACH ROW EXECUTE FUNCTION guard_realtime_merge_plan();

-- The shared invocation owns issuance and drain. Keep the bounded exact
-- command with it so reverse proof never reconstructs state from the caller.
CREATE TABLE managed_realtime_merge_calls (
    fingerprint TEXT NOT NULL REFERENCES managed_realtime_merge_plans(fingerprint),
    phase SMALLINT NOT NULL CHECK(phase BETWEEN 1 AND 4),
    invocation_id TEXT NOT NULL UNIQUE REFERENCES managed_source_prepare_invocations(invocation_id),
    worker_id TEXT NOT NULL CHECK(octet_length(worker_id) BETWEEN 1 AND 1024),
    worker_sha256 BYTEA NOT NULL CHECK(octet_length(worker_sha256)=32),
    request_bytes BYTEA NOT NULL CHECK(octet_length(request_bytes) BETWEEN 1 AND 2097152),
    response_bytes BYTEA CHECK(octet_length(response_bytes) BETWEEN 1 AND 10485760),
    PRIMARY KEY(fingerprint,phase)
);

CREATE TABLE managed_realtime_merge_outputs (
    fingerprint TEXT NOT NULL REFERENCES managed_realtime_merge_plans(fingerprint),
    kind TEXT NOT NULL CHECK(kind IN ('MANIFEST','TRANSACTION','DATA')),
    relative_path TEXT NOT NULL CHECK(octet_length(relative_path) BETWEEN 1 AND 1024),
    provider TEXT NOT NULL CHECK(provider='S3'),
    scope_sha256 TEXT NOT NULL CHECK(scope_sha256 ~ '^[0-9a-f]{64}$'),
    object_key TEXT NOT NULL CHECK(octet_length(object_key) BETWEEN 1 AND 1024),
    bytes BIGINT NOT NULL CHECK(bytes BETWEEN 1 AND CASE WHEN kind='DATA' THEN 67108864 ELSE 8388608 END),
    sha256 TEXT NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
    state TEXT NOT NULL DEFAULT 'RESERVED' CHECK(state IN ('RESERVED','STARTED','ACKNOWLEDGED','VERIFIED')),
    version_id TEXT CHECK(octet_length(version_id) BETWEEN 1 AND 1024 AND version_id<>'null'
                          AND version_id !~ '[[:cntrl:] ]'),
    PRIMARY KEY(fingerprint,kind),
    CHECK((state IN ('ACKNOWLEDGED','VERIFIED'))=(version_id IS NOT NULL)),
    UNIQUE(scope_sha256,object_key)
);

CREATE FUNCTION guard_realtime_merge_call() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    current_call managed_source_prepare_invocations%ROWTYPE;
    original managed_realtime_merge_calls%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original realtime merge call is retained'; END IF;
    PERFORM 1 FROM managed_source_publications WHERE fingerprint=NEW.fingerprint AND state='PREPARING' FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Realtime merge call lacks a pending original publication'; END IF;
    SELECT * INTO current_call FROM managed_source_prepare_invocations a
    WHERE a.invocation_id=NEW.invocation_id AND a.fingerprint=NEW.fingerprint
      AND a.request_sha256=sha256(NEW.request_bytes) AND EXISTS(
        SELECT 1 FROM managed_source_publications p WHERE p.fingerprint=a.fingerprint
          AND p.execution_id=a.execution_id AND p.intent_owner_id=a.issued_owner_id
          AND p.intent_owner_incarnation=a.issued_owner_incarnation AND p.intent_owner_token=a.issued_owner_token)
    FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Missing original issued realtime merge invocation'; END IF;
    IF TG_OP='UPDATE' THEN
        IF (to_jsonb(NEW)-'response_bytes') IS DISTINCT FROM (to_jsonb(OLD)-'response_bytes')
            OR OLD.response_bytes IS NOT NULL OR NEW.response_bytes IS NULL OR current_call.state<>'DRAINED'
            OR current_call.response_sha256 IS DISTINCT FROM sha256(NEW.response_bytes) THEN
            RAISE EXCEPTION 'Invalid original realtime merge drain';
        END IF;
        RETURN NEW;
    END IF;
    IF current_call.state<>'ISSUED' OR NEW.response_bytes IS NOT NULL THEN
        RAISE EXCEPTION 'Realtime merge must be issued before entering its Worker';
    END IF;
    IF NEW.phase>1 THEN
        SELECT * INTO original FROM managed_realtime_merge_calls
        WHERE fingerprint=NEW.fingerprint AND phase=1 AND response_bytes IS NOT NULL;
        IF NOT FOUND OR NOT EXISTS(SELECT 1 FROM managed_realtime_merge_calls
                WHERE fingerprint=NEW.fingerprint AND phase=NEW.phase-1 AND response_bytes IS NOT NULL)
            OR (NEW.phase=3 AND (NEW.worker_id=original.worker_id OR NEW.worker_sha256=original.worker_sha256))
            OR (NEW.phase<>3 AND (NEW.worker_id<>original.worker_id OR NEW.worker_sha256<>original.worker_sha256))
            OR (NEW.phase=2 AND NOT EXISTS(SELECT 1 FROM managed_realtime_merge_outputs
                WHERE fingerprint=NEW.fingerprint AND kind='DATA' AND state='STARTED'))
            OR (NEW.phase=3 AND (SELECT count(*) FROM managed_realtime_merge_outputs
                WHERE fingerprint=NEW.fingerprint AND (state='VERIFIED' OR
                    (kind='DATA' AND state='ACKNOWLEDGED')))<>3)
            OR (NEW.phase=4 AND (SELECT count(*) FROM managed_realtime_merge_outputs
                WHERE fingerprint=NEW.fingerprint AND state='VERIFIED')<>3) THEN
            RAISE EXCEPTION 'Realtime merge requires the original ordered independent Worker cohort';
        END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_realtime_merge_call BEFORE INSERT OR UPDATE OR DELETE ON managed_realtime_merge_calls
    FOR EACH ROW EXECUTE FUNCTION guard_realtime_merge_call();

CREATE FUNCTION guard_realtime_merge_output() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Realtime merge output is retained'; END IF;
    PERFORM 1 FROM managed_source_publications p JOIN managed_realtime_merge_plans m USING(fingerprint)
    JOIN managed_realtime_merge_calls a USING(fingerprint)
    WHERE p.fingerprint=NEW.fingerprint AND p.state='PREPARING' AND a.phase=1 AND a.response_bytes IS NOT NULL
      AND NEW.scope_sha256=p.exact_revision_scope_sha256
      AND NEW.object_key=regexp_replace(p.dataset_uri,'^s3://[^/]+/','')||'/'||NEW.relative_path
      AND CASE NEW.kind WHEN 'MANIFEST' THEN NEW.relative_path=p.manifest_relative_path
          WHEN 'TRANSACTION' THEN NEW.relative_path='_transactions/2-'||m.transaction_uuid::text||'.txn'
          WHEN 'DATA' THEN NEW.relative_path ~ '^data/[^/]+[.]lance$' END
    FOR UPDATE OF p;
    IF NOT FOUND THEN RAISE EXCEPTION 'Realtime output differs from the issued original candidate'; END IF;
    IF TG_OP='INSERT' THEN
        IF NEW.state<>'RESERVED' THEN RAISE EXCEPTION 'Realtime output must be reserved before PUT'; END IF;
    ELSIF (to_jsonb(NEW)-ARRAY['state','version_id']) IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['state','version_id'])
        OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED')
            OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
            OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND OLD.version_id=NEW.version_id
                AND (NEW.kind<>'DATA' OR EXISTS(SELECT 1 FROM managed_realtime_merge_calls
                    WHERE fingerprint=NEW.fingerprint AND phase=3 AND response_bytes IS NOT NULL)))) THEN
        RAISE EXCEPTION 'Realtime merge cannot replay an unconfirmed transfer or change its ACK';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_realtime_merge_output BEFORE INSERT OR UPDATE OR DELETE ON managed_realtime_merge_outputs
    FOR EACH ROW EXECUTE FUNCTION guard_realtime_merge_output();

CREATE FUNCTION require_realtime_generation_acceptance() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE plan managed_realtime_merge_plans%ROWTYPE;
BEGIN
    SELECT * INTO plan FROM managed_realtime_merge_plans WHERE fingerprint=NEW.fingerprint;
    IF NOT FOUND THEN RETURN NEW; END IF;
    IF NEW.row_count IS DISTINCT FROM require_first_realtime_generation(plan)
        OR NEW.payload IS DISTINCT FROM plan.target_payload OR NEW.object_count IS DISTINCT FROM 3
        OR NEW.registered_count<>3 OR OLD.state<>'PREPARED'
        OR (SELECT count(*) FROM managed_realtime_merge_calls a
            JOIN managed_source_prepare_invocations i USING(invocation_id,fingerprint)
            WHERE a.fingerprint=NEW.fingerprint AND i.state='DRAINED'
              AND i.request_sha256=sha256(a.request_bytes) AND i.response_sha256=sha256(a.response_bytes))<>4
        OR (SELECT count(*) FROM managed_realtime_merge_outputs w
            JOIN managed_source_objects o USING(fingerprint,relative_path)
            WHERE w.fingerprint=NEW.fingerprint AND w.state='VERIFIED'
              AND w.bytes=o.size_bytes AND o.purpose='SOURCE' AND o.deleted_at IS NULL)<>3
        OR NOT EXISTS(SELECT 1 FROM managed_realtime_merge_calls a
            JOIN managed_source_exact_closure_seals s USING(fingerprint,invocation_id)
            JOIN managed_source_exact_closure_members b ON b.fingerprint=s.fingerprint
            JOIN managed_realtime_merge_outputs w ON w.fingerprint=b.fingerprint AND w.relative_path=b.relative_path
            WHERE a.fingerprint=NEW.fingerprint AND a.phase=3 AND s.response_sha256=sha256(a.response_bytes)
              AND s.data_count=1 AND b.receipt_fingerprint=b.fingerprint AND w.kind='DATA')
        OR (SELECT count(*) FROM managed_realtime_merge_outputs w
            JOIN managed_source_exact_closure_receipts r USING(fingerprint,relative_path)
            WHERE w.fingerprint=NEW.fingerprint AND w.kind IN ('MANIFEST','DATA')
              AND w.provider=r.provider AND w.scope_sha256=r.scope_sha256 AND w.object_key=r.object_key
              AND w.version_id=r.version_id AND w.bytes=r.size_bytes AND w.sha256=r.content_sha256)<>2 THEN
        RAISE EXCEPTION 'Realtime base switch requires every independent immutable output and a joined retirement';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER require_realtime_generation_acceptance BEFORE UPDATE OF state ON managed_source_publications
    FOR EACH ROW WHEN (NEW.state='ACCEPTED' AND OLD.state<>'ACCEPTED' AND NEW.base_version=2)
    EXECUTE FUNCTION require_realtime_generation_acceptance();

CREATE TRIGGER retain_realtime_plans BEFORE TRUNCATE ON managed_realtime_merge_plans
    FOR EACH STATEMENT EXECUTE FUNCTION guard_realtime_merge_plan();
CREATE TRIGGER retain_realtime_calls BEFORE TRUNCATE ON managed_realtime_merge_calls
    FOR EACH STATEMENT EXECUTE FUNCTION guard_realtime_merge_plan();
CREATE TRIGGER retain_realtime_outputs BEFORE TRUNCATE ON managed_realtime_merge_outputs
    FOR EACH STATEMENT EXECUTE FUNCTION guard_realtime_merge_plan();
