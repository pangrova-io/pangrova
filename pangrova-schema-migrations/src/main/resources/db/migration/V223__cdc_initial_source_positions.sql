-- The existing next-offset row is the sole checkpoint authority.
-- An original provider decision is retained only for newly initialized positions.
ALTER TABLE ingestion_stream_offsets ADD COLUMN initial_position JSONB;

CREATE FUNCTION guard_cdc_initial_source_position()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    evidence JSONB;
    first_offset BIGINT;
    last_offset BIGINT;
    selected_offset BIGINT;
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.initial_position IS NOT NULL AND EXISTS (
                SELECT 1 FROM ingestion_stream_state WHERE stream_name = OLD.stream_name) THEN
            RAISE EXCEPTION 'An initialized CDC checkpoint is retained until its stream is dropped';
        END IF;
        RETURN OLD;
    END IF;
    IF TG_OP = 'UPDATE' THEN
        IF NEW.initial_position IS DISTINCT FROM OLD.initial_position
                OR (OLD.initial_position IS NOT NULL AND (
                    ROW(NEW.stream_name, NEW.topic, NEW.partition_id)
                        IS DISTINCT FROM ROW(OLD.stream_name, OLD.topic, OLD.partition_id)
                    OR NEW.committed_offset < OLD.committed_offset)) THEN
            RAISE EXCEPTION 'The original CDC initial position and its progress are immutable';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.initial_position IS NULL THEN
        -- Existing publication-receipt recovery may establish legacy offsets without provenance.
        RETURN NEW;
    END IF;
    evidence := NEW.initial_position;
    IF jsonb_typeof(evidence) <> 'object'
            OR NOT evidence ?& ARRAY['checkpointId','provider','origin','beginOffset','endOffset','nextOffset']
            OR evidence - 'checkpointId' - 'provider' - 'origin' - 'beginOffset' - 'endOffset' - 'nextOffset'
                <> '{}'::jsonb
            OR jsonb_typeof(evidence->'checkpointId') <> 'string' OR btrim(evidence->>'checkpointId') = ''
            OR jsonb_typeof(evidence->'provider') <> 'string' OR btrim(evidence->>'provider') = ''
            OR jsonb_typeof(evidence->'origin') <> 'string'
            OR evidence->>'origin' NOT IN ('EARLIEST','LATEST','GROUP_COMMITTED')
            OR jsonb_typeof(evidence->'beginOffset') <> 'number'
            OR jsonb_typeof(evidence->'endOffset') <> 'number'
            OR jsonb_typeof(evidence->'nextOffset') <> 'number'
            OR evidence->>'beginOffset' !~ '^(0|[1-9][0-9]*)$'
            OR evidence->>'endOffset' !~ '^(0|[1-9][0-9]*)$'
            OR evidence->>'nextOffset' !~ '^(0|[1-9][0-9]*)$' THEN
        RAISE EXCEPTION 'Invalid original CDC initial position evidence';
    END IF;
    first_offset := (evidence->>'beginOffset')::bigint;
    last_offset := (evidence->>'endOffset')::bigint;
    selected_offset := (evidence->>'nextOffset')::bigint;
    IF NEW.partition_id < 0 OR btrim(NEW.topic) = ''
            OR NEW.committed_offset <> selected_offset
            OR first_offset > selected_offset OR selected_offset > last_offset
            OR (evidence->>'origin' = 'EARLIEST' AND selected_offset <> first_offset)
            OR (evidence->>'origin' = 'LATEST' AND selected_offset <> last_offset)
            OR NOT EXISTS (SELECT 1 FROM ingestion_stream_state s WHERE s.stream_name = NEW.stream_name
                AND s.checkpoint_id = evidence->>'checkpointId' AND s.source_provider = evidence->>'provider'
                AND s.lifecycle_state = 'RUNNING') THEN
        RAISE EXCEPTION 'CDC initial position differs from its current checkpoint or source bounds';
    END IF;
    IF selected_offset <> 0 AND EXISTS (
            SELECT 1 FROM cdc_watermark_policies p
            JOIN ingestion_stream_state s ON s.stream_name = p.stream_name
                AND s.tenant_id = p.tenant_id AND s.checkpoint_id = p.checkpoint_id
            JOIN cdc_watermark_partition_progress w ON w.policy_id = p.policy_id
            WHERE s.stream_name = NEW.stream_name AND w.topic = NEW.topic
                AND w.partition_id = NEW.partition_id) THEN
        RAISE EXCEPTION 'Enrolled CDC watermark partition requires its exact zero origin';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_cdc_initial_source_position
    BEFORE INSERT OR UPDATE OR DELETE ON ingestion_stream_offsets
    FOR EACH ROW EXECUTE FUNCTION guard_cdc_initial_source_position();
