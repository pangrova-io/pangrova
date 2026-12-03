-- Distinguish actual generation-producing publication from a terminal no-work
-- observation of an already published generation. A mode rebuild changes the
-- configuration in the same publication CAS; prior unknown completion evidence
-- is not backfilled or used to claim an operation finished.
CREATE OR REPLACE FUNCTION materialization.has_command_intent(reference JSONB)
RETURNS BOOLEAN LANGUAGE sql IMMUTABLE AS $$
    SELECT COALESCE(
        reference->'intent_version' = '1'::jsonb
        AND jsonb_typeof(reference->'intent') = 'object'
        AND (
            (reference->>'action' = 'unchanged' AND NOT (reference ? 'admission')
                AND ((reference->'intent'->>'operation' = 'CREATE'
                        AND reference->'intent'->'if_not_exists' = 'true'::jsonb)
                    OR reference->'intent'->>'operation' = 'SET_REFRESH_MODE'))
            OR (reference->>'admission' = 'created' AND reference->>'trigger' = 'CREATION'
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

CREATE OR REPLACE FUNCTION materialization.require_new_command_intent()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    reference JSONB;
BEGIN
    IF btrim(NEW.result_reference) LIKE '{%' THEN
        reference := NEW.result_reference::jsonb;
        IF reference ? 'admission' THEN
            IF NOT materialization.has_command_intent(reference)
                    OR reference->>'action' IS DISTINCT FROM reference->>'admission'
                    OR reference ?| ARRAY['attempt','generation'] THEN
                RAISE EXCEPTION 'new materialization attempt command requires an exact requested admission intent';
            END IF;
        ELSIF reference ?| ARRAY['intent','intent_sha256','intent_version'] THEN
            -- No-work completion is the already published generation of the same locked head,
            -- never a claim that this command produced that generation.
            IF reference->>'action' IS DISTINCT FROM 'unchanged'
                    OR NOT materialization.has_command_intent(reference)
                    OR reference ?| ARRAY['attempt','admission','trigger','mode_configuration_applied']
                    OR NOT EXISTS (
                SELECT 1 FROM materialization.objects o
                JOIN materialization.generations g ON g.generation_id=o.published_generation_id
                    AND (g.tenant_id,g.object_name,g.incarnation_id)
                        = (o.tenant_id,o.object_name,o.incarnation_id)
                JOIN materialization.commit_evidence e ON e.attempt_id=g.producing_attempt_id
                    AND e.tenant_id=o.tenant_id
                WHERE o.tenant_id=NEW.tenant_id AND o.state IN ('ACTIVE','SUSPENDED')
                    AND g.state='PUBLISHED' AND g.published_at IS NOT NULL
                    AND reference->>'object'=o.tenant_id || '/' || o.object_name
                    AND reference->>'incarnation'=o.incarnation_id::text
                    AND reference->>'revision'=o.revision::text
                    AND reference->>'definition_revision'=o.definition_revision::text
                    AND reference->>'generation'=g.generation_id::text
                    AND COALESCE(btrim(reference->>'requesting'),'') <> ''
                    AND ((reference->'intent'->>'operation'='CREATE'
                            AND reference->'intent'->>'kind'=o.object_kind)
                        OR (reference->'intent'->>'operation'='SET_REFRESH_MODE'
                            AND reference->'intent'->>'mode'=o.refresh_mode
                            AND reference->'intent'->>'selected_strategy'
                                IS NOT DISTINCT FROM o.incremental_strategy))
            ) THEN
                RAISE EXCEPTION 'unchanged materialization command requires the exact existing published generation';
            END IF;
        END IF;
    END IF;
    RETURN NEW;
END $$;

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
        RAISE EXCEPTION 'a completed command receipt is terminal';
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
                || CASE WHEN admitted->'intent'->>'operation'='SET_REFRESH_MODE'
                    THEN jsonb_build_object('mode_configuration_applied', true)
                    ELSE '{}'::jsonb END
            AND (admitted->'intent'->>'operation' IS DISTINCT FROM 'SET_REFRESH_MODE'
                OR EXISTS (SELECT 1 FROM materialization.objects o
                    WHERE (o.tenant_id,o.object_name,o.incarnation_id,o.definition_revision)
                        = (a.tenant_id,a.object_name,a.incarnation_id,a.definition_revision)
                        AND o.revision=a.base_object_revision + 1
                        AND o.published_generation_id=g.generation_id
                        AND o.refresh_mode=admitted->'intent'->>'mode'
                        AND o.incremental_strategy IS NOT DISTINCT FROM
                            admitted->'intent'->>'selected_strategy'))
    ) THEN
        RAISE EXCEPTION 'publication requires its exact original admitted attempt and generation';
    END IF;
    RETURN NEW;
END $$;
