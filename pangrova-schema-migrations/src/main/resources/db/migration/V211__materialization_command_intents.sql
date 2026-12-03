-- Every new attempt-bearing command stores one immutable versioned requested
-- intent in its original command receipt. The request is independent of
-- mutable source/physical plan versions. Existing positive V210 evidence is
-- preserved; missing original request options cannot be fabricated.
CREATE FUNCTION materialization.has_command_intent(reference JSONB)
RETURNS BOOLEAN LANGUAGE sql IMMUTABLE AS $$
    SELECT COALESCE(
        reference->'intent_version' = '1'::jsonb
        AND jsonb_typeof(reference->'intent') = 'object'
        AND (
            (reference->>'admission' = 'created' AND reference->>'trigger' = 'CREATION'
                AND reference->'intent'->>'operation' IN ('CREATE','CREATE_OR_REPLACE'))
            OR (reference->>'admission' = 'redefined' AND reference->>'trigger' = 'REPAIR'
                AND reference->'intent'->>'operation' = 'CREATE_OR_REPLACE')
            OR (reference->>'admission' = 'reserved' AND reference->>'trigger' IN ('MANUAL','SCHEDULED')
                AND reference->'intent'->>'operation' = 'REFRESH'
                AND reference->'intent'->>'trigger' = reference->>'trigger'
                AND ((reference->>'trigger' = 'MANUAL' AND reference->'intent'->'due' = 'null'::jsonb)
                    OR (reference->>'trigger' = 'SCHEDULED'
                        AND jsonb_typeof(reference->'intent'->'due') = 'string')))
            OR (reference->>'admission' = 'reserved' AND reference->>'trigger' = 'REPAIR'
                AND reference->'intent'->>'operation' = 'SET_REFRESH_MODE'))
        AND jsonb_typeof(reference->'intent_sha256') = 'string'
        AND reference->>'intent_sha256' ~ '^[0-9a-f]{64}$', FALSE)
$$;

CREATE FUNCTION materialization.require_new_command_intent()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    reference JSONB;
BEGIN
    IF btrim(NEW.result_reference) LIKE '{%' THEN
        reference := NEW.result_reference::jsonb;
        IF reference ? 'admission' AND (
                NOT materialization.has_command_intent(reference)
                OR reference->>'action' IS DISTINCT FROM reference->>'admission'
                OR reference ?| ARRAY['attempt','generation']) THEN
            RAISE EXCEPTION 'new materialization attempt command requires an exact requested admission intent';
        END IF;
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER materialization_command_intent_required
    BEFORE INSERT ON materialization.commands
    FOR EACH ROW EXECUTE FUNCTION materialization.require_new_command_intent();

-- The permanent transition accepts only the exact typed admission and its
-- positively published attempt/generation. Neither a terminal receipt nor
-- an unrelated DDL receipt can be changed by this operation.
CREATE OR REPLACE FUNCTION materialization.validate_command_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    admitted JSONB;
    scope JSONB;
    published JSONB;
    admission TEXT;
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'materialization commands are append-only';
    END IF;
    IF (NEW.tenant_id, NEW.command_id, NEW.created_at)
            IS DISTINCT FROM (OLD.tenant_id, OLD.command_id, OLD.created_at) THEN
        RAISE EXCEPTION 'materialization command identity is immutable';
    END IF;
    IF materialization.is_publication_reference(OLD.result_reference) THEN
        RAISE EXCEPTION 'a publication receipt is terminal';
    END IF;
    admitted := OLD.result_reference::jsonb;
    published := NEW.result_reference::jsonb;
    admission := admitted->>'admission';
    -- Existing V210 receipts have no complete request proof; keep those bytes
    -- unchanged for recovery of already admitted work, never manufacture intent.
    IF (admitted ?| ARRAY['intent', 'intent_sha256', 'intent_version'])
            AND NOT materialization.has_command_intent(admitted) THEN
        RAISE EXCEPTION 'original materialization command intent is incomplete';
    END IF;
    scope := admitted - 'intent' - 'intent_sha256' - 'intent_version';
    IF admission IS NULL OR admission NOT IN ('created', 'redefined', 'reserved')
            OR admitted->>'action' IS DISTINCT FROM admission
            OR NOT EXISTS (
        SELECT 1
        FROM materialization.attempts a
        JOIN materialization.generations g ON g.producing_attempt_id = a.attempt_id
            AND (g.tenant_id, g.object_name, g.incarnation_id, g.definition_revision)
                = (a.tenant_id, a.object_name, a.incarnation_id, a.definition_revision)
        JOIN materialization.commit_evidence e ON e.attempt_id = a.attempt_id AND e.tenant_id = a.tenant_id
        WHERE a.tenant_id = OLD.tenant_id AND a.command_id = OLD.command_id
            AND a.state = 'PUBLISHED' AND g.state = 'PUBLISHED' AND g.published_at IS NOT NULL
            AND ((admission = 'created' AND a.trigger_kind = 'CREATION')
                OR (admission = 'redefined' AND a.trigger_kind = 'REPAIR')
                OR (admission = 'reserved' AND a.trigger_kind IN ('MANUAL', 'SCHEDULED', 'REPAIR')))
            AND scope = jsonb_build_object(
                'object', a.tenant_id || '/' || a.object_name,
                'incarnation', a.incarnation_id::text,
                'requesting', a.requesting_principal,
                'admission', admission,
                'action', admission,
                'trigger', a.trigger_kind,
                'revision', a.base_object_revision,
                'base_revision', a.base_object_revision,
                'definition_revision', a.definition_revision)
            AND published = admitted || jsonb_build_object(
                'action', 'published',
                'attempt', a.attempt_id::text,
                'generation', g.generation_id::text,
                'revision', a.base_object_revision + 1)
    ) THEN
        RAISE EXCEPTION 'publication requires its exact original admitted attempt and generation';
    END IF;
    RETURN NEW;
END $$;
