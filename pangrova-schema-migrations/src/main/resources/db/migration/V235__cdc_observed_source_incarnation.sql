-- A new checkpoint has no physical association until the exact configured provider
-- is positively observed under the current checkpoint owner. Historical progress
-- and original receipts remain unknown; no data or identity is backfilled.
ALTER TABLE ingestion_stream_state ADD COLUMN source_incarnation TEXT,
    ADD CONSTRAINT chk_ingestion_source_incarnation
        CHECK (source_incarnation IS NULL OR btrim(source_incarnation) <> '');
ALTER TABLE write_commit_journal ADD COLUMN cdc_source_provider TEXT,
    ADD COLUMN cdc_source_incarnation TEXT,
    ADD CONSTRAINT chk_write_cdc_physical_source
        CHECK ((cdc_source_provider IS NULL AND cdc_source_incarnation IS NULL)
            OR (cdc_stream_id IS NOT NULL AND cdc_source_provider IS NOT NULL
                AND cdc_source_incarnation IS NOT NULL AND btrim(cdc_source_provider) <> ''
                AND btrim(cdc_source_incarnation) <> ''));
ALTER TABLE write_commit_receipts ADD COLUMN cdc_source_provider TEXT,
    ADD COLUMN cdc_source_incarnation TEXT,
    ADD CONSTRAINT chk_receipt_cdc_physical_source
        CHECK ((cdc_source_provider IS NULL AND cdc_source_incarnation IS NULL)
            OR (cdc_write AND cdc_stream_id IS NOT NULL AND cdc_source_provider IS NOT NULL
                AND cdc_source_incarnation IS NOT NULL AND btrim(cdc_source_provider) <> ''
                AND btrim(cdc_source_incarnation) <> ''));

CREATE FUNCTION guard_cdc_checkpoint_source_incarnation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.source_incarnation IS NOT NULL THEN
            RAISE EXCEPTION 'CDC checkpoint source requires a current positive initial observation';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.source_incarnation IS NOT NULL THEN
        IF OLD.source_incarnation IS DISTINCT FROM NEW.source_incarnation
                OR OLD.source_provider IS DISTINCT FROM NEW.source_provider
                OR ROW(OLD.stream_name, OLD.tenant_id, OLD.checkpoint_id)
                    IS DISTINCT FROM ROW(NEW.stream_name, NEW.tenant_id, NEW.checkpoint_id) THEN
            RAISE EXCEPTION 'CDC checkpoint physical source is immutable';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.source_incarnation IS NOT NULL THEN
        IF OLD.lifecycle_state <> 'RUNNING' OR NEW.lifecycle_state <> 'RUNNING'
                OR ROW(OLD.stream_name, OLD.tenant_id, OLD.checkpoint_id, OLD.epoch,
                        OLD.coordinator_id, OLD.source_provider, OLD.source_properties, OLD.source_format)
                    IS DISTINCT FROM ROW(NEW.stream_name, NEW.tenant_id, NEW.checkpoint_id, NEW.epoch,
                        NEW.coordinator_id, NEW.source_provider, NEW.source_properties, NEW.source_format)
                OR EXISTS (SELECT 1 FROM ingestion_stream_offsets o
                    WHERE o.stream_name = OLD.stream_name)
                OR EXISTS (SELECT 1 FROM write_commit_receipts r
                    WHERE r.tenant_id = OLD.tenant_id AND r.cdc_stream_id = OLD.stream_name
                        AND r.cdc_source_epoch = OLD.checkpoint_id
                        AND r.state IN ('PENDING', 'COMMITTED'))
                OR EXISTS (SELECT 1 FROM cdc_watermark_policies p
                    WHERE p.tenant_id = OLD.tenant_id AND p.stream_name = OLD.stream_name
                        AND p.checkpoint_id = OLD.checkpoint_id
                        AND (p.enrollment->'inventory'->>'provider' IS DISTINCT FROM NEW.source_provider
                            OR p.enrollment->'inventory'->>'incarnation' IS DISTINCT FROM NEW.source_incarnation)) THEN
            RAISE EXCEPTION 'CDC checkpoint cannot reassociate unknown or different physical source progress';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER cdc_checkpoint_source_incarnation_guard BEFORE INSERT OR UPDATE ON ingestion_stream_state
FOR EACH ROW EXECUTE FUNCTION guard_cdc_checkpoint_source_incarnation();

CREATE FUNCTION guard_cdc_write_source_incarnation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF ROW(OLD.cdc_source_provider, OLD.cdc_source_incarnation)
                IS DISTINCT FROM ROW(NEW.cdc_source_provider, NEW.cdc_source_incarnation) THEN
            RAISE EXCEPTION 'CDC admitted physical source is immutable';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.cdc_stream_id IS NULL THEN
        RETURN NEW;
    END IF;
    IF NEW.cdc_source_provider IS NULL OR NEW.cdc_source_incarnation IS NULL THEN
        RAISE EXCEPTION 'New CDC intent requires exact observed checkpoint physical source';
    END IF;
    -- Lock the original checkpoint during admission. Recovery of an already
    -- admitted historical receipt does not invent source evidence or reopen a broker.
    PERFORM 1 FROM ingestion_stream_state s
        WHERE s.stream_name = NEW.cdc_stream_id AND s.tenant_id = NEW.tenant_id
            AND s.checkpoint_id = NEW.cdc_source_epoch AND s.lifecycle_state = 'RUNNING'
            AND s.source_provider = NEW.cdc_source_provider
            AND s.source_incarnation = NEW.cdc_source_incarnation
        FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'CDC intent differs from the original checkpoint physical source';
    END IF;
    IF EXISTS (
            SELECT 1 FROM jsonb_array_elements(NEW.cdc_offset_ranges) AS range_item
            WHERE NOT EXISTS (SELECT 1 FROM ingestion_stream_offsets o
                WHERE o.stream_name=NEW.cdc_stream_id AND o.topic=range_item->>'topic'
                    AND o.partition_id=(range_item->>'partition')::integer AND o.initial_position IS NOT NULL)) THEN
        RAISE EXCEPTION 'CDC intent contains a partition without its original initialized position';
    END IF;
    IF NEW.cdc_watermark_policy_evidence IS NOT NULL
            AND (NEW.cdc_watermark_policy_evidence->'inventory'->>'provider'
                    IS DISTINCT FROM NEW.cdc_source_provider
                OR NEW.cdc_watermark_policy_evidence->'inventory'->>'incarnation'
                    IS DISTINCT FROM NEW.cdc_source_incarnation) THEN
        RAISE EXCEPTION 'CDC watermark evidence differs from its original physical source';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER write_cdc_source_incarnation_guard BEFORE INSERT OR UPDATE ON write_commit_journal
FOR EACH ROW EXECUTE FUNCTION guard_cdc_write_source_incarnation();

-- A known checkpoint is enrolled only after the complete original zero-position vector is frozen.
CREATE OR REPLACE FUNCTION validate_cdc_watermark_enrollment()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'CDC watermark enrollment is retained';
    END IF;
    IF TG_OP = 'INSERT' THEN
        PERFORM require_cdc_watermark_policy_shape(NEW.enrollment);
        PERFORM 1 FROM ingestion_stream_state s
            WHERE s.tenant_id=NEW.tenant_id AND s.stream_name=NEW.stream_name
                AND s.checkpoint_id=NEW.checkpoint_id AND s.source_format=NEW.source_format
                AND s.source_provider=NEW.enrollment->'inventory'->>'provider'
                AND s.source_incarnation=NEW.enrollment->'inventory'->>'incarnation'
                AND s.lifecycle_state='RUNNING'
            FOR UPDATE;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'New CDC watermark policy requires its original observed checkpoint physical source';
        END IF;
        IF NEW.enrollment->>'policyId' <> NEW.policy_id::text OR NEW.state <> 'INITIALIZING'
                OR NEW.frontier_ns IS NOT NULL OR NEW.last_receipt_fingerprint IS NOT NULL
                OR EXISTS (SELECT 1 FROM jsonb_array_elements(NEW.enrollment->'inventory'->'partitions')
                    WHERE (value->>'beginOffset')::bigint <> 0)
                OR NOT EXISTS (SELECT 1 FROM ingestion_stream_offsets o WHERE o.stream_name=NEW.stream_name)
                OR EXISTS (SELECT 1 FROM ingestion_stream_offsets o WHERE o.stream_name=NEW.stream_name
                    AND (o.committed_offset<>0 OR o.initial_position IS NULL
                        OR o.initial_position->>'checkpointId' IS DISTINCT FROM NEW.checkpoint_id
                        OR o.initial_position->>'provider' IS DISTINCT FROM NEW.enrollment->'inventory'->>'provider'
                        OR (o.initial_position->>'beginOffset')::bigint IS DISTINCT FROM 0::bigint
                        OR (o.initial_position->>'nextOffset')::bigint IS DISTINCT FROM 0::bigint))
                OR EXISTS (SELECT o.topic,o.partition_id FROM ingestion_stream_offsets o
                    WHERE o.stream_name=NEW.stream_name
                    EXCEPT SELECT e->>'topic',(e->>'partition')::integer
                        FROM jsonb_array_elements(NEW.enrollment->'inventory'->'partitions') e)
                OR EXISTS (SELECT e->>'topic',(e->>'partition')::integer
                        FROM jsonb_array_elements(NEW.enrollment->'inventory'->'partitions') e
                    EXCEPT SELECT o.topic,o.partition_id FROM ingestion_stream_offsets o
                        WHERE o.stream_name=NEW.stream_name)
                OR EXISTS (SELECT 1 FROM write_commit_receipts r WHERE r.tenant_id=NEW.tenant_id
                    AND r.cdc_stream_id=NEW.stream_name AND r.cdc_source_epoch=NEW.checkpoint_id) THEN
            RAISE EXCEPTION 'CDC watermark enrollment requires its complete verified original zero-position vector';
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

-- The current observed first-source association and its original typed initial
-- positions are one atomic transition. Check the committed row versions, not
-- the speculative INSERT arm of an offset upsert. Historical unknown rows
-- and their original receipt settlement remain untouched.
CREATE FUNCTION require_known_cdc_source_initial_evidence()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM ingestion_stream_state s
            WHERE s.stream_name = NEW.stream_name AND s.tenant_id = NEW.tenant_id
                AND s.checkpoint_id = NEW.checkpoint_id AND s.source_incarnation IS NOT NULL)
            AND (NOT EXISTS (SELECT 1 FROM ingestion_stream_offsets o
                    WHERE o.stream_name = NEW.stream_name)
                OR EXISTS (SELECT 1 FROM ingestion_stream_offsets o
                    WHERE o.stream_name = NEW.stream_name AND o.initial_position IS NULL)) THEN
        RAISE EXCEPTION 'CDC observed checkpoint requires original typed initial position evidence';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER cdc_known_source_initial_evidence
AFTER UPDATE ON ingestion_stream_state
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
WHEN (OLD.source_incarnation IS NULL AND NEW.source_incarnation IS NOT NULL)
EXECUTE FUNCTION require_known_cdc_source_initial_evidence();

CREATE FUNCTION require_known_cdc_offset_initial_evidence()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM ingestion_stream_state s
            WHERE s.stream_name = NEW.stream_name AND s.source_incarnation IS NOT NULL)
            AND EXISTS (SELECT 1 FROM ingestion_stream_offsets o
                WHERE o.stream_name = NEW.stream_name AND o.topic = NEW.topic
                    AND o.partition_id = NEW.partition_id AND o.initial_position IS NULL) THEN
        RAISE EXCEPTION 'CDC observed offset requires its original typed initial position';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER cdc_known_offset_initial_evidence
AFTER INSERT OR UPDATE ON ingestion_stream_offsets
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
EXECUTE FUNCTION require_known_cdc_offset_initial_evidence();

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
            cdc_event_time_evidence, cdc_watermark_policy_evidence,
            cdc_source_provider, cdc_source_incarnation)
        VALUES (NEW.query_id, NEW.tenant_id, NEW.catalog_name, NEW.table_name, NEW.write_mode,
            NEW.base_snapshot_id, NEW.commit_fingerprint, NEW.state,
            CASE WHEN NEW.state <> 'PENDING' THEN NEW.timestamp_ms END,
            NEW.copy_claim_key IS NOT NULL, NEW.cdc_stream_id IS NOT NULL,
            CASE WHEN NEW.state = 'COMMITTED' THEN NEW.published_version END,
            CASE WHEN NEW.state = 'COMMITTED' THEN NEW.manifest_sha256 END,
            NEW.cdc_stream_id, NEW.cdc_source_epoch, NEW.cdc_offset_ranges,
            CASE WHEN NEW.cdc_stream_id IS NOT NULL THEN NEW.timestamp_ms END, NEW.cdc_event_time_evidence, NEW.cdc_watermark_policy_evidence,
            NEW.cdc_source_provider, NEW.cdc_source_incarnation);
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
            AND cdc_watermark_policy_evidence IS NOT DISTINCT FROM NEW.cdc_watermark_policy_evidence
            AND cdc_source_provider IS NOT DISTINCT FROM NEW.cdc_source_provider
            AND cdc_source_incarnation IS NOT DISTINCT FROM NEW.cdc_source_incarnation;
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
                    AND w.cdc_source_provider IS NOT DISTINCT FROM NEW.cdc_source_provider
                    AND w.cdc_source_incarnation IS NOT DISTINCT FROM NEW.cdc_source_incarnation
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
                AND w.cdc_watermark_policy_evidence IS NOT DISTINCT FROM NEW.cdc_watermark_policy_evidence
                AND w.cdc_source_provider IS NOT DISTINCT FROM NEW.cdc_source_provider
                AND w.cdc_source_incarnation IS NOT DISTINCT FROM NEW.cdc_source_incarnation)
            OR ROW(OLD.query_id, OLD.tenant_id, OLD.catalog_name, OLD.table_name, OLD.write_mode,
                OLD.base_snapshot_id, OLD.commit_fingerprint, OLD.copy_write, OLD.cdc_write,
                OLD.cdc_stream_id, OLD.cdc_source_epoch, OLD.cdc_offset_ranges, OLD.cdc_event_time_evidence,
                OLD.cdc_watermark_policy_evidence, OLD.cdc_source_provider, OLD.cdc_source_incarnation)
                IS DISTINCT FROM ROW(NEW.query_id, NEW.tenant_id, NEW.catalog_name, NEW.table_name,
                NEW.write_mode, NEW.base_snapshot_id, NEW.commit_fingerprint, NEW.copy_write, NEW.cdc_write,
                NEW.cdc_stream_id, NEW.cdc_source_epoch, NEW.cdc_offset_ranges, NEW.cdc_event_time_evidence,
                NEW.cdc_watermark_policy_evidence, NEW.cdc_source_provider, NEW.cdc_source_incarnation) THEN
        RAISE EXCEPTION 'Write receipt mutation differs from its terminal journal';
    END IF;
    RETURN NEW;
END;
$$;
