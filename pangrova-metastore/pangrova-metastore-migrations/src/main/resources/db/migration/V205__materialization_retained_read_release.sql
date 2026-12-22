-- Release a V203 role only after its V204 positive retirement and a settled
-- materialization attempt. Preserve original acquisition and drain receipts.
CREATE TABLE materialization.retained_read_releases (
    attempt_id UUID NOT NULL,
    role VARCHAR(16) NOT NULL,
    intent_id UUID NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    terminal_event_id UUID NOT NULL,
    state VARCHAR(16) NOT NULL DEFAULT 'RELEASING' CHECK (state IN ('RELEASING','RELEASED')),
    started_at TIMESTAMPTZ(6) NOT NULL DEFAULT clock_timestamp(),
    confirmed_at TIMESTAMPTZ(6),
    observed_catalog_sha256 CHAR(64),
    observed_table_uuid UUID,
    observed_table_location TEXT CHECK (octet_length(observed_table_location) BETWEEN 1 AND 8192),
    observed_snapshot BIGINT CHECK (observed_snapshot > 0),
    observed_pin_owner VARCHAR(128),
    observed_metadata_location TEXT CHECK (octet_length(observed_metadata_location) BETWEEN 1 AND 8192),
    PRIMARY KEY (attempt_id,role),
    FOREIGN KEY (attempt_id,role) REFERENCES materialization.retained_read_holds (attempt_id,role),
    FOREIGN KEY (attempt_id,terminal_event_id)
        REFERENCES materialization.retained_execution_terminals (attempt_id,event_id),
    CHECK ((state='RELEASING' AND confirmed_at IS NULL AND observed_catalog_sha256 IS NULL
            AND observed_table_uuid IS NULL AND observed_table_location IS NULL
            AND observed_snapshot IS NULL AND observed_pin_owner IS NULL AND observed_metadata_location IS NULL)
        OR (state='RELEASED' AND confirmed_at IS NOT NULL AND confirmed_at>=started_at
            AND observed_catalog_sha256 IS NOT NULL AND observed_catalog_sha256 ~ '^[0-9a-f]{64}$'
            AND observed_table_uuid IS NOT NULL AND observed_table_location IS NOT NULL
            AND observed_snapshot IS NOT NULL AND observed_pin_owner IS NOT NULL
            AND observed_metadata_location IS NOT NULL AND btrim(observed_metadata_location)<>''))
);

CREATE TABLE materialization.retained_read_release_completions (
    attempt_id UUID PRIMARY KEY REFERENCES materialization.retained_execution_drain_receipts (attempt_id),
    terminal_event_id UUID NOT NULL,
    released_at TIMESTAMPTZ(6) NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (attempt_id,terminal_event_id)
        REFERENCES materialization.retained_execution_terminals (attempt_id,event_id)
);

-- Existing attempt then generation lock order; the same generation row
-- serializes collection. The retired execution cannot acquire more V203 holds.
-- Absence of an anchor is only an additional guard, never proof of drain.
CREATE FUNCTION materialization.require_retained_release_ready(p_attempt UUID)
RETURNS materialization.retained_read_holds LANGUAGE plpgsql AS $$
DECLARE
    attempt materialization.attempts%ROWTYPE;
    base materialization.retained_read_holds%ROWTYPE;
    enrolled materialization.retained_execution_enrollments%ROWTYPE;
    drained materialization.retained_execution_drain_receipts%ROWTYPE;
BEGIN
    SELECT * INTO attempt FROM materialization.attempts a WHERE a.attempt_id=p_attempt FOR UPDATE;
    IF NOT FOUND OR attempt.state NOT IN ('PUBLISHED','FAILED','ABANDONED','SUPERSEDED')
        OR attempt.refresh_kind<>'INCREMENTAL_AFFECTED_KEY' THEN
        RAISE EXCEPTION 'retained release requires a settled original attempt';
    END IF;
    SELECT * INTO base FROM materialization.retained_read_holds h
        WHERE h.attempt_id=p_attempt AND h.role='BASE_PHYSICAL';
    IF NOT FOUND OR base.base_generation_id IS DISTINCT FROM attempt.base_generation_id
        OR base.execution_anchor IS DISTINCT FROM attempt.execution_anchor
        OR NOT EXISTS (SELECT 1 FROM materialization.generations g WHERE g.generation_id=base.base_generation_id
                       AND g.producing_attempt_id=base.base_producing_attempt_id FOR UPDATE)
        OR (SELECT count(*) FROM materialization.retained_read_holds h
            WHERE h.attempt_id=p_attempt AND h.state='HELD')<>3 THEN
        RAISE EXCEPTION 'retained release requires all original positively held inputs and base generation';
    END IF;
    SELECT * INTO enrolled FROM materialization.retained_execution_enrollments e WHERE e.attempt_id=p_attempt;
    SELECT * INTO drained FROM materialization.retained_execution_drain_receipts d WHERE d.attempt_id=p_attempt;
    IF NOT FOUND OR enrolled.attempt_id IS NULL
        OR (enrolled.execution_anchor,enrolled.owner_id,enrolled.owner_incarnation,
            enrolled.owner_fencing_token,enrolled.control_epoch)
            IS DISTINCT FROM (base.execution_anchor,base.owner_id,base.owner_incarnation,
                base.execution_fencing_token,base.control_epoch)
        OR drained.coordinator_work_token<>base.execution_fencing_token
        OR EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=base.execution_anchor)
        OR EXISTS (SELECT 1 FROM write_commit_journal j WHERE j.query_id=base.execution_anchor
                   AND j.state='PENDING') THEN
        RAISE EXCEPTION 'retained release requires exact positive retirement and resolved publication';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM materialization.retained_read_release_completions c
                   WHERE c.attempt_id=p_attempt) AND NOT EXISTS (
        SELECT 1 FROM materialization.reader_pins p WHERE p.generation_id=base.base_generation_id
            AND p.reader_kind='REFRESH_ATTEMPT' AND p.reader_id=p_attempt::text
            AND p.owner='materialization-attempt:' || p_attempt::text
            AND p.expires_at='infinity'::timestamptz FOR UPDATE) THEN
        RAISE EXCEPTION 'retained release requires the original protected base reader';
    END IF;
    RETURN base;
END $$;

CREATE FUNCTION materialization.validate_retained_read_release()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    original materialization.retained_read_holds%ROWTYPE;
    drained materialization.retained_execution_drain_receipts%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'retained release evidence cannot be removed';
    END IF;
    PERFORM materialization.require_retained_release_ready(NEW.attempt_id);
    SELECT * INTO original FROM materialization.retained_read_holds h
        WHERE h.attempt_id=NEW.attempt_id AND h.role=NEW.role;
    SELECT * INTO drained FROM materialization.retained_execution_drain_receipts d WHERE d.attempt_id=NEW.attempt_id;
    IF original.state IS DISTINCT FROM 'HELD'
        OR NEW.terminal_event_id IS DISTINCT FROM drained.terminal_event_id
        OR EXISTS (SELECT 1 FROM materialization.retained_read_release_completions c
                   WHERE c.attempt_id=NEW.attempt_id) THEN
        RAISE EXCEPTION 'retained release must identify an original held role and positive retirement';
    END IF;
    IF TG_OP='INSERT' THEN
        IF NEW.state<>'RELEASING' THEN
            RAISE EXCEPTION 'retained release intent must precede connector I/O';
        END IF;
        NEW.started_at := GREATEST(clock_timestamp(),drained.retired_at,original.held_at);
    ELSE
        IF (NEW.attempt_id,NEW.role,NEW.intent_id,NEW.terminal_event_id,NEW.started_at)
            IS DISTINCT FROM (OLD.attempt_id,OLD.role,OLD.intent_id,OLD.terminal_event_id,OLD.started_at)
            OR OLD.state<>'RELEASING' OR NEW.state<>'RELEASED'
            OR (NEW.observed_catalog_sha256,NEW.observed_table_uuid,NEW.observed_table_location,
                NEW.observed_snapshot,NEW.observed_pin_owner)
                IS DISTINCT FROM (original.catalog_sha256,original.table_uuid,original.table_location,
                    original.selected_snapshot,original.pin_owner) THEN
            RAISE EXCEPTION 'retained release receipt differs from its original immutable hold';
        END IF;
        NEW.confirmed_at := GREATEST(clock_timestamp(),OLD.started_at);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_retained_read_release_validate
    BEFORE INSERT OR UPDATE OR DELETE ON materialization.retained_read_releases
    FOR EACH ROW EXECUTE FUNCTION materialization.validate_retained_read_release();
CREATE TRIGGER materialization_retained_read_release_truncate
    BEFORE TRUNCATE ON materialization.retained_read_releases
    FOR EACH STATEMENT EXECUTE FUNCTION materialization.reject_append_only_mutation();

CREATE FUNCTION materialization.validate_retained_read_release_completion()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    drained materialization.retained_execution_drain_receipts%ROWTYPE;
    latest TIMESTAMPTZ(6);
BEGIN
    PERFORM materialization.require_retained_release_ready(NEW.attempt_id);
    SELECT * INTO drained FROM materialization.retained_execution_drain_receipts d WHERE d.attempt_id=NEW.attempt_id;
    IF NEW.terminal_event_id IS DISTINCT FROM drained.terminal_event_id
        OR (SELECT count(*) FROM materialization.retained_read_releases r
            WHERE r.attempt_id=NEW.attempt_id AND r.state='RELEASED'
                AND r.terminal_event_id=drained.terminal_event_id)<>3 THEN
        RAISE EXCEPTION 'retained release completion requires all three exact connector receipts';
    END IF;
    SELECT max(r.confirmed_at) INTO latest FROM materialization.retained_read_releases r
        WHERE r.attempt_id=NEW.attempt_id;
    NEW.released_at := GREATEST(clock_timestamp(),latest);
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_retained_read_release_completion_validate
    BEFORE INSERT ON materialization.retained_read_release_completions
    FOR EACH ROW EXECUTE FUNCTION materialization.validate_retained_read_release_completion();
CREATE TRIGGER materialization_retained_read_release_completion_immutable
    BEFORE UPDATE OR DELETE ON materialization.retained_read_release_completions
    FOR EACH ROW EXECUTE FUNCTION materialization.reject_append_only_mutation();
CREATE TRIGGER materialization_retained_read_release_completion_truncate
    BEFORE TRUNCATE ON materialization.retained_read_release_completions
    FOR EACH STATEMENT EXECUTE FUNCTION materialization.reject_append_only_mutation();

-- Preserve the old compatibility fence until all three releases have been
-- confirmed. A previous-version collector additionally sees the immutable
-- V203 rows and conservatively retains the generation even after completion.
CREATE OR REPLACE FUNCTION materialization.preserve_retained_read_reader()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.reader_kind='REFRESH_ATTEMPT' AND EXISTS (
        SELECT 1 FROM materialization.retained_read_holds h WHERE h.role='BASE_PHYSICAL'
            AND h.base_generation_id=OLD.generation_id AND h.attempt_id::text=OLD.reader_id
            AND NOT EXISTS (SELECT 1 FROM materialization.retained_read_release_completions c
                            WHERE c.attempt_id=h.attempt_id)) THEN
        RETURN NULL;
    END IF;
    RETURN OLD;
END $$;

CREATE FUNCTION materialization.release_retained_read_base()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM materialization.reader_pins p USING materialization.retained_read_holds h
        WHERE h.attempt_id=NEW.attempt_id AND h.role='BASE_PHYSICAL' AND p.generation_id=h.base_generation_id
            AND p.reader_kind='REFRESH_ATTEMPT' AND p.reader_id=h.attempt_id::text
            AND p.owner='materialization-attempt:' || h.attempt_id::text
            AND p.expires_at='infinity'::timestamptz;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'original retained base reader disappeared during release';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_retained_read_release_base
    AFTER INSERT ON materialization.retained_read_release_completions
    FOR EACH ROW EXECUTE FUNCTION materialization.release_retained_read_base();

-- Do not resurrect an already settled retained reader through a late old
-- heartbeat or stale repeat pin. Unrelated reader rows are unaffected.
CREATE FUNCTION materialization.prevent_released_retained_reader()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.reader_kind='REFRESH_ATTEMPT' AND EXISTS (
        SELECT 1 FROM materialization.retained_read_holds h
        JOIN materialization.retained_read_release_completions c ON c.attempt_id=h.attempt_id
        WHERE h.role='BASE_PHYSICAL' AND h.base_generation_id=NEW.generation_id
            AND h.attempt_id::text=NEW.reader_id) THEN
        RAISE EXCEPTION 'released retained base reader cannot be reacquired';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_retained_read_reader_no_reacquire
    BEFORE INSERT OR UPDATE ON materialization.reader_pins
    FOR EACH ROW EXECUTE FUNCTION materialization.prevent_released_retained_reader();
