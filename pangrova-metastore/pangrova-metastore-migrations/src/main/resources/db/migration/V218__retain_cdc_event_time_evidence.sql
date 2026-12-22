-- Retain actual event-time evidence with its original write intent and compact outcome.
-- NULL represents unknown evidence, including existing receipts and workers without this contract.
-- No backfill: a committed offset or processing timestamp is not event-time evidence.
ALTER TABLE write_commit_journal
    ADD COLUMN cdc_event_time_evidence JSONB,
    ADD CONSTRAINT chk_write_cdc_event_time_scope CHECK
        (cdc_event_time_evidence IS NULL OR cdc_stream_id IS NOT NULL);
ALTER TABLE write_commit_receipts
    ADD COLUMN cdc_event_time_evidence JSONB,
    ADD CONSTRAINT chk_receipt_cdc_event_time_scope CHECK
        (cdc_event_time_evidence IS NULL OR cdc_stream_id IS NOT NULL);

CREATE FUNCTION validate_write_cdc_event_time()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    evidence JSONB := NEW.cdc_event_time_evidence;
    item JSONB;
    point JSONB;
    expected_range JSONB;
    ordinal BIGINT;
    consumed BIGINT;
    controls BIGINT;
    decoded BIGINT;
    missing BIGINT;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF OLD.cdc_event_time_evidence IS DISTINCT FROM evidence THEN
            RAISE EXCEPTION 'CDC event-time evidence is immutable';
        END IF;
        RETURN NEW;
    END IF;
    IF evidence IS NULL THEN
        RETURN NEW;
    END IF;
    IF NEW.cdc_stream_id IS NULL OR NEW.cdc_offset_ranges IS NULL
            OR jsonb_typeof(evidence) <> 'object'
            OR NOT evidence ?& ARRAY['version','sourceFormat','ranges']
            OR evidence - 'version' - 'sourceFormat' - 'ranges' <> '{}'::jsonb
            OR jsonb_typeof(evidence->'version') <> 'number'
            OR evidence->>'version' <> '1'
            OR jsonb_typeof(evidence->'sourceFormat') <> 'string'
            OR btrim(evidence->>'sourceFormat') = ''
            OR jsonb_typeof(evidence->'ranges') <> 'array' THEN
        RAISE EXCEPTION 'Invalid CDC event-time evidence';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM ingestion_stream_state s
            WHERE s.stream_name = NEW.cdc_stream_id AND s.tenant_id = NEW.tenant_id
                AND s.checkpoint_id = NEW.cdc_source_epoch
                AND s.source_format = evidence->>'sourceFormat') THEN
        RAISE EXCEPTION 'CDC event-time receipt differs from its admitted stream format';
    END IF;
    IF jsonb_array_length(evidence->'ranges') <> jsonb_array_length(NEW.cdc_offset_ranges) THEN
        RAISE EXCEPTION 'CDC event-time evidence must cover every admitted offset range';
    END IF;
    FOR item, ordinal IN SELECT value, ordinality
            FROM jsonb_array_elements(evidence->'ranges') WITH ORDINALITY LOOP
        expected_range := NEW.cdc_offset_ranges->((ordinal - 1)::integer);
        IF jsonb_typeof(item) <> 'object'
                OR NOT item ?& ARRAY['range','consumedRecords','controlRecords','decodedEnvelopes',
                    'missingEventTimes','earliest','latest']
                OR item - 'range' - 'consumedRecords' - 'controlRecords' - 'decodedEnvelopes'
                    - 'missingEventTimes' - 'earliest' - 'latest' <> '{}'::jsonb
                OR (item->'range')::text IS DISTINCT FROM expected_range::text
                OR expected_range->>'partition' !~ '^(0|[1-9][0-9]*)$'
                OR expected_range->>'startOffset' !~ '^(0|[1-9][0-9]*)$'
                OR expected_range->>'endOffset' !~ '^(0|[1-9][0-9]*)$'
                OR EXISTS (SELECT 1 FROM jsonb_each(item) AS e(key,value)
                    WHERE key IN ('consumedRecords','controlRecords','decodedEnvelopes','missingEventTimes')
                        AND (jsonb_typeof(value) <> 'number' OR value::text !~ '^(0|[1-9][0-9]*)$'
                            OR value::numeric > 9223372036854775807)) THEN
            RAISE EXCEPTION 'Invalid CDC range event-time evidence';
        END IF;
        consumed := (item->>'consumedRecords')::bigint;
        controls := (item->>'controlRecords')::bigint;
        decoded := (item->>'decodedEnvelopes')::bigint;
        missing := (item->>'missingEventTimes')::bigint;
        IF consumed > (expected_range->>'endOffset')::bigint - (expected_range->>'startOffset')::bigint
                OR controls > consumed OR decoded < consumed - controls
                OR (consumed = controls AND decoded <> 0)
                OR missing > decoded
                OR (decoded > missing) <> (item->'earliest' <> 'null'::jsonb)
                OR (item->'earliest' = 'null'::jsonb) <> (item->'latest' = 'null'::jsonb) THEN
            RAISE EXCEPTION 'CDC event-time counts differ from admitted range';
        END IF;
        IF item->'earliest' <> 'null'::jsonb THEN
            FOR point IN SELECT item->'earliest' UNION ALL SELECT item->'latest' LOOP
                IF jsonb_typeof(point) <> 'object'
                        OR NOT point ?& ARRAY['seconds','nanos']
                        OR point - 'seconds' - 'nanos' <> '{}'::jsonb
                        OR jsonb_typeof(point->'seconds') <> 'number'
                        OR jsonb_typeof(point->'nanos') <> 'number'
                        OR point->>'seconds' !~ '^-?(0|[1-9][0-9]*)$'
                        OR point->>'nanos' !~ '^(0|[1-9][0-9]*)$' THEN
                    RAISE EXCEPTION 'Invalid CDC event-time instant';
                END IF;
                IF (point->>'seconds')::numeric NOT BETWEEN -31557014167219200 AND 31556889864403199
                        OR (point->>'nanos')::numeric NOT BETWEEN 0 AND 999999999 THEN
                    RAISE EXCEPTION 'CDC event-time instant is out of bounds';
                END IF;
            END LOOP;
            IF ROW((item->'earliest'->>'seconds')::bigint, (item->'earliest'->>'nanos')::integer)
                    > ROW((item->'latest'->>'seconds')::bigint, (item->'latest'->>'nanos')::integer) THEN
                RAISE EXCEPTION 'CDC event-time minimum exceeds maximum';
            END IF;
        END IF;
    END LOOP;
    IF EXISTS (
        SELECT 1 FROM (
            SELECT (value->>'startOffset')::bigint AS range_start,
                lag((value->>'endOffset')::bigint) OVER (
                    PARTITION BY value->>'topic', (value->>'partition')::integer
                    ORDER BY (value->>'startOffset')::bigint, (value->>'endOffset')::bigint) AS previous_end
            FROM jsonb_array_elements(NEW.cdc_offset_ranges)
        ) ordered_ranges WHERE range_start < previous_end
    ) THEN
        RAISE EXCEPTION 'CDC event-time receipt contains overlapping admitted ranges';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER write_commit_cdc_event_time_guard
BEFORE INSERT OR UPDATE ON write_commit_journal
FOR EACH ROW EXECUTE FUNCTION validate_write_cdc_event_time();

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
            cdc_event_time_evidence)
        VALUES (NEW.query_id, NEW.tenant_id, NEW.catalog_name, NEW.table_name, NEW.write_mode,
            NEW.base_snapshot_id, NEW.commit_fingerprint, NEW.state,
            CASE WHEN NEW.state <> 'PENDING' THEN NEW.timestamp_ms END,
            NEW.copy_claim_key IS NOT NULL, NEW.cdc_stream_id IS NOT NULL,
            CASE WHEN NEW.state = 'COMMITTED' THEN NEW.published_version END,
            CASE WHEN NEW.state = 'COMMITTED' THEN NEW.manifest_sha256 END,
            NEW.cdc_stream_id, NEW.cdc_source_epoch, NEW.cdc_offset_ranges,
            CASE WHEN NEW.cdc_stream_id IS NOT NULL THEN NEW.timestamp_ms END, NEW.cdc_event_time_evidence);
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
            AND cdc_event_time_evidence IS NOT DISTINCT FROM NEW.cdc_event_time_evidence;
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
                AND w.cdc_event_time_evidence IS NOT DISTINCT FROM NEW.cdc_event_time_evidence)
            OR ROW(OLD.query_id, OLD.tenant_id, OLD.catalog_name, OLD.table_name, OLD.write_mode,
                OLD.base_snapshot_id, OLD.commit_fingerprint, OLD.copy_write, OLD.cdc_write,
                OLD.cdc_stream_id, OLD.cdc_source_epoch, OLD.cdc_offset_ranges, OLD.cdc_event_time_evidence)
                IS DISTINCT FROM ROW(NEW.query_id, NEW.tenant_id, NEW.catalog_name, NEW.table_name,
                NEW.write_mode, NEW.base_snapshot_id, NEW.commit_fingerprint, NEW.copy_write, NEW.cdc_write,
                NEW.cdc_stream_id, NEW.cdc_source_epoch, NEW.cdc_offset_ranges, NEW.cdc_event_time_evidence) THEN
        RAISE EXCEPTION 'Write receipt mutation differs from its terminal journal';
    END IF;
    RETURN NEW;
END;
$$;
