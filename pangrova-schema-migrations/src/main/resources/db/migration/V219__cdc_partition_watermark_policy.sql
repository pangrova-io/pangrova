-- Private exact source-lifetime event-time progress; no implicit enrollment or old receipt backfill.
ALTER TABLE write_commit_journal ADD COLUMN cdc_watermark_policy_evidence JSONB,
    ADD CONSTRAINT chk_write_watermark_policy_scope CHECK
        (cdc_watermark_policy_evidence IS NULL OR cdc_event_time_evidence IS NOT NULL);
ALTER TABLE write_commit_receipts ADD COLUMN cdc_watermark_policy_evidence JSONB,
    ADD CONSTRAINT chk_receipt_watermark_policy_scope CHECK
        (cdc_watermark_policy_evidence IS NULL OR cdc_event_time_evidence IS NOT NULL);

CREATE TABLE cdc_watermark_policies (
    policy_id UUID PRIMARY KEY,
    tenant_id VARCHAR(255) NOT NULL,
    stream_name VARCHAR(255) NOT NULL,
    checkpoint_id VARCHAR(255) NOT NULL,
    source_format VARCHAR(64) NOT NULL,
    enrollment JSONB NOT NULL,
    state VARCHAR(32) NOT NULL CHECK (state IN ('INITIALIZING','ACTIVE','BLOCKED_UNKNOWN','BLOCKED_LATE',
        'BLOCKED_SOURCE_CHANGED','BLOCKED_COVERAGE')),
    frontier_ns NUMERIC(26,0),
    last_receipt_fingerprint VARCHAR(64) REFERENCES write_commit_receipts(commit_fingerprint),
    UNIQUE (tenant_id, stream_name, checkpoint_id),
    CHECK (frontier_ns BETWEEN -31557014167219200000000000 AND 31556889864403199999999999),
    CHECK ((state <> 'ACTIVE' OR frontier_ns IS NOT NULL)
        AND (state <> 'INITIALIZING' OR frontier_ns IS NULL))
);

CREATE TABLE cdc_watermark_partition_progress (
    policy_id UUID NOT NULL REFERENCES cdc_watermark_policies(policy_id),
    topic VARCHAR(512) NOT NULL,
    partition_id INTEGER NOT NULL CHECK (partition_id >= 0),
    covered_offset BIGINT NOT NULL CHECK (covered_offset >= 0),
    max_event_ns NUMERIC(26,0),
    last_receipt_fingerprint VARCHAR(64) REFERENCES write_commit_receipts(commit_fingerprint),
    PRIMARY KEY (policy_id, topic, partition_id),
    CHECK (max_event_ns BETWEEN -31557014167219200000000000 AND 31556889864403199999999999)
);

-- One strict versioned shape shared by enrollment and original write evidence.
CREATE FUNCTION require_cdc_watermark_policy_shape(policy JSONB)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    inventory JSONB;
    delay JSONB;
    item JSONB;
BEGIN
    IF jsonb_typeof(policy) <> 'object'
            OR NOT policy ?& ARRAY['version','policyId','allowedLateness','inventory']
            OR policy - 'version' - 'policyId' - 'allowedLateness' - 'inventory' <> '{}'::jsonb
            OR jsonb_typeof(policy->'version') <> 'number' OR policy->>'version' <> '1'
            OR jsonb_typeof(policy->'policyId') <> 'string'
            OR (policy->>'policyId')::uuid::text <> policy->>'policyId' THEN
        RAISE EXCEPTION 'Invalid CDC watermark policy identity';
    END IF;
    delay := policy->'allowedLateness';
    inventory := policy->'inventory';
    IF jsonb_typeof(delay) <> 'object' OR NOT delay ?& ARRAY['seconds','nanos']
            OR delay - 'seconds' - 'nanos' <> '{}'::jsonb
            OR jsonb_typeof(delay->'seconds') <> 'number' OR jsonb_typeof(delay->'nanos') <> 'number'
            OR delay->>'seconds' !~ '^(0|[1-9][0-9]*)$' OR delay->>'nanos' !~ '^(0|[1-9][0-9]*)$'
            OR (delay->>'seconds')::numeric > 9223372036854775807
            OR (delay->>'nanos')::numeric > 999999999
            OR jsonb_typeof(inventory) <> 'object'
            OR NOT inventory ?& ARRAY['provider','incarnation','partitions']
            OR inventory - 'provider' - 'incarnation' - 'partitions' <> '{}'::jsonb
            OR jsonb_typeof(inventory->'provider') <> 'string' OR btrim(inventory->>'provider') = ''
            OR jsonb_typeof(inventory->'incarnation') <> 'string' OR btrim(inventory->>'incarnation') = ''
            OR jsonb_typeof(inventory->'partitions') <> 'array' THEN
        RAISE EXCEPTION 'Invalid CDC watermark policy bounds or inventory';
    END IF;
    IF jsonb_array_length(inventory->'partitions') = 0 THEN
        RAISE EXCEPTION 'CDC watermark requires a complete nonempty inventory';
    END IF;
    FOR item IN SELECT value FROM jsonb_array_elements(inventory->'partitions') LOOP
        IF jsonb_typeof(item) <> 'object'
                OR NOT item ?& ARRAY['topic','partition','beginOffset','endOffset']
                OR item - 'topic' - 'partition' - 'beginOffset' - 'endOffset' <> '{}'::jsonb
                OR jsonb_typeof(item->'topic') <> 'string' OR btrim(item->>'topic') = ''
                OR jsonb_typeof(item->'partition') <> 'number'
                OR jsonb_typeof(item->'beginOffset') <> 'number'
                OR jsonb_typeof(item->'endOffset') <> 'number'
                OR item->>'partition' !~ '^(0|[1-9][0-9]*)$'
                OR item->>'beginOffset' !~ '^(0|[1-9][0-9]*)$'
                OR item->>'endOffset' !~ '^(0|[1-9][0-9]*)$'
                OR (item->>'partition')::numeric > 2147483647
                OR (item->>'endOffset')::numeric > 9223372036854775807
                OR (item->>'beginOffset')::numeric > (item->>'endOffset')::numeric THEN
            RAISE EXCEPTION 'Invalid CDC watermark partition extent';
        END IF;
    END LOOP;
    IF EXISTS (SELECT 1 FROM jsonb_array_elements(inventory->'partitions')
            GROUP BY value->>'topic', (value->>'partition')::integer HAVING count(*) <> 1) THEN
        RAISE EXCEPTION 'Duplicate CDC watermark partition extent';
    END IF;
END;
$$;

CREATE FUNCTION cdc_watermark_membership(policy JSONB)
RETURNS JSONB LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT jsonb_agg(jsonb_build_array(value->'topic',value->'partition')
        ORDER BY value->>'topic', (value->>'partition')::integer)
    FROM jsonb_array_elements(policy->'inventory'->'partitions')
$$;

CREATE FUNCTION cdc_watermark_lateness_ns(policy JSONB)
RETURNS NUMERIC LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT (policy->'allowedLateness'->>'seconds')::numeric * 1000000000
        + (policy->'allowedLateness'->>'nanos')::numeric
$$;

CREATE FUNCTION validate_cdc_watermark_enrollment()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'CDC watermark enrollment is retained';
    END IF;
    IF TG_OP = 'INSERT' THEN
        PERFORM require_cdc_watermark_policy_shape(NEW.enrollment);
        IF NEW.enrollment->>'policyId' <> NEW.policy_id::text OR NEW.state <> 'INITIALIZING'
                OR NEW.frontier_ns IS NOT NULL OR NEW.last_receipt_fingerprint IS NOT NULL
                OR EXISTS (SELECT 1 FROM jsonb_array_elements(NEW.enrollment->'inventory'->'partitions')
                    WHERE (value->>'beginOffset')::bigint <> 0)
                OR NOT EXISTS (SELECT 1 FROM ingestion_stream_state s WHERE s.tenant_id=NEW.tenant_id
                    AND s.stream_name=NEW.stream_name AND s.checkpoint_id=NEW.checkpoint_id
                    AND s.source_format=NEW.source_format
                    AND s.source_provider=NEW.enrollment->'inventory'->>'provider'
                    AND s.lifecycle_state='RUNNING')
                OR EXISTS (SELECT 1 FROM ingestion_stream_offsets o WHERE o.stream_name=NEW.stream_name)
                OR EXISTS (SELECT 1 FROM write_commit_receipts r WHERE r.tenant_id=NEW.tenant_id
                    AND r.cdc_stream_id=NEW.stream_name AND r.cdc_source_epoch=NEW.checkpoint_id) THEN
            RAISE EXCEPTION 'CDC watermark enrollment requires an empty current checkpoint and exact source origin';
        END IF;
        RETURN NEW;
    END IF;
    IF ROW(NEW.policy_id, NEW.tenant_id, NEW.stream_name, NEW.checkpoint_id, NEW.source_format, NEW.enrollment)
            IS DISTINCT FROM ROW(OLD.policy_id, OLD.tenant_id, OLD.stream_name, OLD.checkpoint_id,
                OLD.source_format, OLD.enrollment)
            OR OLD.state LIKE 'BLOCKED_%'
            OR (OLD.frontier_ns IS NOT NULL AND (NEW.frontier_ns IS NULL OR NEW.frontier_ns < OLD.frontier_ns))
            OR NOT EXISTS (SELECT 1 FROM write_commit_receipts r WHERE r.commit_fingerprint=NEW.last_receipt_fingerprint
                AND r.tenant_id=NEW.tenant_id AND r.cdc_stream_id=NEW.stream_name
                AND r.cdc_source_epoch=NEW.checkpoint_id AND r.state='COMMITTED') THEN
        RAISE EXCEPTION 'CDC watermark progress differs from its original policy or accepted receipt';
    END IF;
    IF NEW.state LIKE 'BLOCKED_%' THEN
        IF NEW.frontier_ns IS DISTINCT FROM OLD.frontier_ns THEN
            RAISE EXCEPTION 'Blocked CDC watermark must retain its previous historical frontier';
        END IF;
        RETURN NEW;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER cdc_watermark_policy_guard BEFORE INSERT OR UPDATE OR DELETE ON cdc_watermark_policies
FOR EACH ROW EXECUTE FUNCTION validate_cdc_watermark_enrollment();

CREATE FUNCTION validate_cdc_watermark_partition()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    enrolled cdc_watermark_policies%ROWTYPE;
    accepted_end BIGINT;
    accepted_max NUMERIC;
    accepted_min NUMERIC;
    missing NUMERIC;
    gap BOOLEAN;
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'CDC watermark partition authority is retained';
    END IF;
    SELECT * INTO enrolled FROM cdc_watermark_policies WHERE policy_id=NEW.policy_id;
    IF NOT FOUND OR enrolled.state LIKE 'BLOCKED_%'
            OR NOT EXISTS (SELECT 1 FROM jsonb_array_elements(enrolled.enrollment->'inventory'->'partitions')
                WHERE value->>'topic'=NEW.topic AND (value->>'partition')::integer=NEW.partition_id) THEN
        RAISE EXCEPTION 'CDC watermark partition is not enrolled';
    END IF;
    IF TG_OP = 'INSERT' THEN
        IF NEW.covered_offset<>0 OR NEW.max_event_ns IS NOT NULL OR NEW.last_receipt_fingerprint IS NOT NULL
                OR enrolled.state <> 'INITIALIZING' OR enrolled.last_receipt_fingerprint IS NOT NULL THEN
            RAISE EXCEPTION 'CDC watermark partition requires initial source origin';
        END IF;
        RETURN NEW;
    END IF;
    IF ROW(NEW.policy_id,NEW.topic,NEW.partition_id) IS DISTINCT FROM ROW(OLD.policy_id,OLD.topic,OLD.partition_id)
            OR NEW.covered_offset <= OLD.covered_offset THEN
        RAISE EXCEPTION 'CDC watermark partition identity or coverage cannot regress';
    END IF;
    SELECT max((observation->'range'->>'endOffset')::bigint),
            max((observation->'latest'->>'seconds')::numeric * 1000000000
                + (observation->'latest'->>'nanos')::numeric),
            min((observation->'earliest'->>'seconds')::numeric * 1000000000
                + (observation->'earliest'->>'nanos')::numeric),
            sum((observation->>'missingEventTimes')::bigint)
        INTO accepted_end, accepted_max, accepted_min, missing
    FROM write_commit_receipts r CROSS JOIN LATERAL jsonb_array_elements(r.cdc_event_time_evidence->'ranges') observation
    WHERE r.commit_fingerprint=NEW.last_receipt_fingerprint AND r.state='COMMITTED'
        AND r.tenant_id=enrolled.tenant_id AND r.cdc_stream_id=enrolled.stream_name
        AND r.cdc_source_epoch=enrolled.checkpoint_id
        AND r.cdc_watermark_policy_evidence->>'policyId'=NEW.policy_id::text
        AND r.cdc_watermark_policy_evidence->'allowedLateness'=enrolled.enrollment->'allowedLateness'
        AND r.cdc_watermark_policy_evidence->'inventory'->>'provider'=enrolled.enrollment->'inventory'->>'provider'
        AND r.cdc_watermark_policy_evidence->'inventory'->>'incarnation'=enrolled.enrollment->'inventory'->>'incarnation'
        AND cdc_watermark_membership(r.cdc_watermark_policy_evidence)=cdc_watermark_membership(enrolled.enrollment)
        AND observation->'range'->>'topic'=NEW.topic
        AND (observation->'range'->>'partition')::integer=NEW.partition_id
        AND (observation->'range'->>'endOffset')::bigint>OLD.covered_offset;
    SELECT EXISTS(SELECT 1 FROM (
        SELECT (thing->'range'->>'startOffset')::bigint AS range_start,
            lag((thing->'range'->>'endOffset')::bigint,1,OLD.covered_offset) OVER (
                ORDER BY (thing->'range'->>'startOffset')::bigint,
                    (thing->'range'->>'endOffset')::bigint) AS predecessor
        FROM write_commit_receipts r CROSS JOIN LATERAL jsonb_array_elements(r.cdc_event_time_evidence->'ranges') thing
        WHERE r.commit_fingerprint=NEW.last_receipt_fingerprint
            AND thing->'range'->>'topic'=NEW.topic
            AND (thing->'range'->>'partition')::integer=NEW.partition_id
            AND (thing->'range'->>'endOffset')::bigint>OLD.covered_offset
    ) ordered WHERE range_start<>predecessor) INTO gap;
    IF accepted_end IS NULL OR accepted_end<>NEW.covered_offset OR missing<>0 OR gap
            OR OLD.covered_offset<>coalesce((SELECT committed_offset FROM ingestion_stream_offsets
                WHERE stream_name=enrolled.stream_name AND topic=NEW.topic AND partition_id=NEW.partition_id),0)
            OR NEW.max_event_ns IS DISTINCT FROM greatest(OLD.max_event_ns,accepted_max)
            OR (accepted_min IS NOT NULL AND OLD.max_event_ns IS NOT NULL
                AND accepted_min < OLD.max_event_ns-cdc_watermark_lateness_ns(enrolled.enrollment))
            OR (accepted_min IS NOT NULL AND enrolled.frontier_ns IS NOT NULL AND accepted_min<enrolled.frontier_ns) THEN
        RAISE EXCEPTION 'CDC watermark partition progress differs from exact accepted range evidence';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER cdc_watermark_partition_guard BEFORE INSERT OR UPDATE OR DELETE ON cdc_watermark_partition_progress
FOR EACH ROW EXECUTE FUNCTION validate_cdc_watermark_partition();

CREATE FUNCTION require_cdc_watermark_atomic_ack(requested UUID)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    enrolled cdc_watermark_policies%ROWTYPE;
    members BIGINT;
    known BIGINT;
    exact_frontier NUMERIC;
BEGIN
    SELECT * INTO enrolled FROM cdc_watermark_policies WHERE policy_id=requested;
    IF enrolled.state LIKE 'BLOCKED_%' THEN
        RETURN;
    END IF;
    SELECT count(*), count(max_event_ns), min(max_event_ns-cdc_watermark_lateness_ns(enrolled.enrollment))
        INTO members,known,exact_frontier
        FROM cdc_watermark_partition_progress WHERE policy_id=requested;
    IF members<>jsonb_array_length(enrolled.enrollment->'inventory'->'partitions')
            OR (enrolled.state='ACTIVE' AND (known<>members OR enrolled.frontier_ns IS DISTINCT FROM exact_frontier))
            OR (enrolled.state='INITIALIZING' AND known=members)
            OR EXISTS(SELECT 1 FROM cdc_watermark_partition_progress p
                LEFT JOIN ingestion_stream_offsets o ON o.stream_name=enrolled.stream_name
                    AND o.topic=p.topic AND o.partition_id=p.partition_id
                WHERE p.policy_id=requested AND p.covered_offset<>coalesce(o.committed_offset,0))
            OR EXISTS(SELECT 1 FROM ingestion_stream_offsets o WHERE o.stream_name=enrolled.stream_name
                AND NOT EXISTS(SELECT 1 FROM cdc_watermark_partition_progress p WHERE p.policy_id=requested
                    AND p.topic=o.topic AND p.partition_id=o.partition_id)) THEN
        RAISE EXCEPTION 'CDC watermark progress must match its exact atomic offset acknowledgement';
    END IF;
    RETURN;
END;
$$;

CREATE FUNCTION validate_cdc_watermark_atomic_ack()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM require_cdc_watermark_atomic_ack(NEW.policy_id);
    RETURN NEW;
END;
$$;

CREATE FUNCTION validate_cdc_watermark_partition_ack()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    enrolled cdc_watermark_policies%ROWTYPE;
    progress cdc_watermark_partition_progress%ROWTYPE;
BEGIN
    SELECT * INTO enrolled FROM cdc_watermark_policies WHERE policy_id=NEW.policy_id;
    IF enrolled.state LIKE 'BLOCKED_%' THEN
        RETURN NEW;
    END IF;
    SELECT * INTO progress FROM cdc_watermark_partition_progress WHERE policy_id=NEW.policy_id
        AND topic=NEW.topic AND partition_id=NEW.partition_id;
    IF NOT FOUND OR progress.last_receipt_fingerprint IS DISTINCT FROM enrolled.last_receipt_fingerprint
            OR progress.covered_offset<>coalesce((SELECT committed_offset FROM ingestion_stream_offsets
                WHERE stream_name=enrolled.stream_name AND topic=NEW.topic AND partition_id=NEW.partition_id),0) THEN
        RAISE EXCEPTION 'CDC watermark progress must match its exact atomic offset acknowledgement';
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION require_cdc_watermark_offset_row(stream VARCHAR, partition_topic VARCHAR, partition_number INTEGER)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    enrolled cdc_watermark_policies%ROWTYPE;
    covered BIGINT;
BEGIN
    SELECT p.* INTO enrolled FROM cdc_watermark_policies p JOIN ingestion_stream_state s
        ON s.stream_name=p.stream_name AND s.tenant_id=p.tenant_id AND s.checkpoint_id=p.checkpoint_id
        WHERE s.stream_name=stream;
    IF NOT FOUND OR enrolled.state LIKE 'BLOCKED_%' THEN
        RETURN;
    END IF;
    SELECT covered_offset INTO covered FROM cdc_watermark_partition_progress
        WHERE policy_id=enrolled.policy_id AND topic=partition_topic AND partition_id=partition_number;
    IF NOT FOUND OR covered<>coalesce((SELECT committed_offset FROM ingestion_stream_offsets
            WHERE stream_name=stream AND topic=partition_topic AND partition_id=partition_number),0) THEN
        RAISE EXCEPTION 'CDC watermark progress must match its exact atomic offset acknowledgement';
    END IF;
END;
$$;

CREATE FUNCTION validate_cdc_watermark_offset_change()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        PERFORM require_cdc_watermark_offset_row(OLD.stream_name, OLD.topic, OLD.partition_id);
    ELSIF TG_OP='UPDATE' THEN
        IF ROW(OLD.stream_name,OLD.topic,OLD.partition_id)
                IS DISTINCT FROM ROW(NEW.stream_name,NEW.topic,NEW.partition_id) THEN
            PERFORM require_cdc_watermark_offset_row(OLD.stream_name, OLD.topic, OLD.partition_id);
        END IF;
        PERFORM require_cdc_watermark_offset_row(NEW.stream_name, NEW.topic, NEW.partition_id);
    ELSE
        PERFORM require_cdc_watermark_offset_row(NEW.stream_name, NEW.topic, NEW.partition_id);
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER cdc_watermark_offset_atomic_ack
AFTER INSERT OR UPDATE OR DELETE ON ingestion_stream_offsets
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION validate_cdc_watermark_offset_change();

CREATE CONSTRAINT TRIGGER cdc_watermark_policy_atomic_ack AFTER INSERT OR UPDATE ON cdc_watermark_policies
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION validate_cdc_watermark_atomic_ack();
CREATE CONSTRAINT TRIGGER cdc_watermark_partition_atomic_ack AFTER INSERT OR UPDATE ON cdc_watermark_partition_progress
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION validate_cdc_watermark_partition_ack();

CREATE FUNCTION validate_cdc_watermark_write_evidence()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    evidence JSONB := NEW.cdc_watermark_policy_evidence;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF OLD.cdc_watermark_policy_evidence IS DISTINCT FROM evidence THEN
            RAISE EXCEPTION 'CDC watermark policy evidence is immutable';
        END IF;
        RETURN NEW;
    END IF;
    IF evidence IS NULL THEN
        RETURN NEW;
    END IF;
    PERFORM require_cdc_watermark_policy_shape(evidence);
    IF NEW.cdc_event_time_evidence IS NULL
            OR NOT EXISTS (SELECT 1 FROM cdc_watermark_policies p
                JOIN ingestion_stream_state s ON s.stream_name=p.stream_name AND s.tenant_id=p.tenant_id
                    AND s.checkpoint_id=p.checkpoint_id
                WHERE p.policy_id=(evidence->>'policyId')::uuid AND p.tenant_id=NEW.tenant_id
                    AND p.stream_name=NEW.cdc_stream_id AND p.checkpoint_id=NEW.cdc_source_epoch
                    AND p.enrollment->'allowedLateness'=evidence->'allowedLateness'
                    AND s.source_format=NEW.cdc_event_time_evidence->>'sourceFormat'
                    AND s.source_provider=evidence->'inventory'->>'provider') THEN
        RAISE EXCEPTION 'CDC watermark evidence requires original enrolled stream policy and actual source';
    END IF;
    IF EXISTS (WITH extents AS MATERIALIZED (
            SELECT value->>'topic' AS topic, value->>'partition' AS partition,
                (value->>'beginOffset')::bigint AS begin_offset, (value->>'endOffset')::bigint AS end_offset
                FROM jsonb_array_elements(evidence->'inventory'->'partitions')
        )
        SELECT 1 FROM jsonb_array_elements(NEW.cdc_offset_ranges) AS range_item
            LEFT JOIN extents e ON e.topic=range_item->>'topic' AND e.partition=range_item->>'partition'
            WHERE e.topic IS NULL OR e.begin_offset>(range_item->>'startOffset')::bigint
                OR e.end_offset<(range_item->>'endOffset')::bigint) THEN
        RAISE EXCEPTION 'CDC watermark policy inventory does not cover its admitted ranges';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER write_cdc_watermark_policy_guard BEFORE INSERT OR UPDATE ON write_commit_journal
FOR EACH ROW EXECUTE FUNCTION validate_cdc_watermark_write_evidence();

CREATE OR REPLACE FUNCTION synchronize_write_commit_receipt()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        -- An existing terminal receipt alone conflicts with re-admission after redo is gone.
        -- The unique reservation makes this safe even across a concurrent retirement.
        INSERT INTO write_commit_receipts (
            query_id, tenant_id, catalog_name, table_name, write_mode, base_snapshot_id,
            commit_fingerprint, state, finalized_at_ms, copy_write, cdc_write, published_version, manifest_sha256,
            cdc_stream_id, cdc_source_epoch, cdc_offset_ranges, cdc_checkpoint_timestamp_ms,
            cdc_event_time_evidence, cdc_watermark_policy_evidence)
        VALUES (NEW.query_id, NEW.tenant_id, NEW.catalog_name, NEW.table_name, NEW.write_mode,
            NEW.base_snapshot_id, NEW.commit_fingerprint, NEW.state,
            CASE WHEN NEW.state <> 'PENDING' THEN NEW.timestamp_ms END,
            NEW.copy_claim_key IS NOT NULL, NEW.cdc_stream_id IS NOT NULL,
            CASE WHEN NEW.state = 'COMMITTED' THEN NEW.published_version END,
            CASE WHEN NEW.state = 'COMMITTED' THEN NEW.manifest_sha256 END,
            NEW.cdc_stream_id, NEW.cdc_source_epoch, NEW.cdc_offset_ranges,
            CASE WHEN NEW.cdc_stream_id IS NOT NULL THEN NEW.timestamp_ms END, NEW.cdc_event_time_evidence, NEW.cdc_watermark_policy_evidence);
    ELSIF NEW.state <> OLD.state THEN
        IF OLD.state <> 'PENDING' OR NEW.state NOT IN ('COMMITTED', 'ABORTED') THEN
            RAISE EXCEPTION 'Write receipt terminal outcome cannot be changed';
        END IF;
        UPDATE write_commit_receipts SET state = NEW.state,
            cdc_checkpoint_timestamp_ms = CASE WHEN NEW.cdc_stream_id IS NOT NULL THEN NEW.timestamp_ms END,
            finalized_at_ms = (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint,
            published_version = NEW.published_version, manifest_sha256 = NEW.manifest_sha256
        WHERE query_id = NEW.query_id AND commit_fingerprint = NEW.commit_fingerprint AND state = 'PENDING'
            AND tenant_id = NEW.tenant_id AND catalog_name = NEW.catalog_name AND table_name = NEW.table_name
            AND write_mode IS NOT DISTINCT FROM NEW.write_mode AND base_snapshot_id = NEW.base_snapshot_id
            AND copy_write = (NEW.copy_claim_key IS NOT NULL) AND cdc_write = (NEW.cdc_stream_id IS NOT NULL)
            AND cdc_event_time_evidence IS NOT DISTINCT FROM NEW.cdc_event_time_evidence
            AND cdc_watermark_policy_evidence IS NOT DISTINCT FROM NEW.cdc_watermark_policy_evidence;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'Write terminal receipt requires its exact pending identity';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION validate_write_commit_receipt_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NOT EXISTS (SELECT 1 FROM write_commit_journal w
                WHERE w.query_id = NEW.query_id AND w.commit_fingerprint = NEW.commit_fingerprint
                    AND w.state = NEW.state AND w.tenant_id = NEW.tenant_id
                    AND w.catalog_name = NEW.catalog_name AND w.table_name = NEW.table_name
                    AND w.write_mode IS NOT DISTINCT FROM NEW.write_mode
                    AND w.base_snapshot_id = NEW.base_snapshot_id
                    AND (w.copy_claim_key IS NOT NULL) = NEW.copy_write
                    AND (w.cdc_stream_id IS NOT NULL) = NEW.cdc_write
                    AND ROW(w.cdc_stream_id, w.cdc_source_epoch, w.cdc_offset_ranges,
                            CASE WHEN w.cdc_stream_id IS NOT NULL THEN w.timestamp_ms END)
                        IS NOT DISTINCT FROM ROW(NEW.cdc_stream_id, NEW.cdc_source_epoch,
                            NEW.cdc_offset_ranges, NEW.cdc_checkpoint_timestamp_ms)
                    AND w.cdc_event_time_evidence IS NOT DISTINCT FROM NEW.cdc_event_time_evidence
                    AND w.cdc_watermark_policy_evidence IS NOT DISTINCT FROM NEW.cdc_watermark_policy_evidence
                    AND (NEW.state = 'PENDING' OR
                        (w.published_version IS NOT DISTINCT FROM NEW.published_version
                            AND w.manifest_sha256 IS NOT DISTINCT FROM NEW.manifest_sha256))) THEN
            RAISE EXCEPTION 'Write receipt insertion requires its exact journal authority';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP <> 'UPDATE' OR OLD.state <> 'PENDING' OR NEW.state NOT IN ('COMMITTED', 'ABORTED') THEN
        RAISE EXCEPTION 'Write commit receipt is immutable';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM write_commit_journal w
            WHERE w.query_id = OLD.query_id AND w.commit_fingerprint = OLD.commit_fingerprint
                AND w.state = NEW.state
                AND (CASE WHEN w.cdc_stream_id IS NOT NULL THEN w.timestamp_ms END)
                        IS NOT DISTINCT FROM NEW.cdc_checkpoint_timestamp_ms
                AND w.published_version IS NOT DISTINCT FROM NEW.published_version
                AND w.manifest_sha256 IS NOT DISTINCT FROM NEW.manifest_sha256
                AND w.cdc_event_time_evidence IS NOT DISTINCT FROM NEW.cdc_event_time_evidence
                AND w.cdc_watermark_policy_evidence IS NOT DISTINCT FROM NEW.cdc_watermark_policy_evidence)
            OR ROW(OLD.query_id, OLD.tenant_id, OLD.catalog_name, OLD.table_name, OLD.write_mode,
                OLD.base_snapshot_id, OLD.commit_fingerprint, OLD.copy_write, OLD.cdc_write,
                OLD.cdc_stream_id, OLD.cdc_source_epoch, OLD.cdc_offset_ranges, OLD.cdc_event_time_evidence, OLD.cdc_watermark_policy_evidence)
                IS DISTINCT FROM ROW(NEW.query_id, NEW.tenant_id, NEW.catalog_name, NEW.table_name,
                NEW.write_mode, NEW.base_snapshot_id, NEW.commit_fingerprint, NEW.copy_write, NEW.cdc_write,
                NEW.cdc_stream_id, NEW.cdc_source_epoch, NEW.cdc_offset_ranges, NEW.cdc_event_time_evidence, NEW.cdc_watermark_policy_evidence) THEN
        RAISE EXCEPTION 'Write receipt mutation differs from its terminal journal';
    END IF;
    RETURN NEW;
END;
$$;
