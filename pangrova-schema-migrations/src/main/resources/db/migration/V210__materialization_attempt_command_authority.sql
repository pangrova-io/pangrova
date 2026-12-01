-- Preserve the original command identity as part of every immutable attempt.
-- A recovered committed attempt must publish the same command, not a synthetic
-- recovery command that could cause the same scheduler window to execute again.
ALTER TABLE materialization.attempts ADD COLUMN command_id VARCHAR(128);

-- A pre-existing attempt is admitted only when its sole original reservation
-- event proves the exact command, physical generation and original scope.
-- Do not guess missing, conflicting, or historically renamed event identities.
WITH single_reservation AS (
    SELECT attempt_id
    FROM materialization.events
    WHERE event_type = 'ATTEMPT_RESERVED' AND attempt_id IS NOT NULL
    GROUP BY attempt_id HAVING COUNT(*) = 1
), exact_reservation AS (
    SELECT a.attempt_id, e.command_id
    FROM materialization.attempts a
    JOIN single_reservation s ON s.attempt_id = a.attempt_id
    JOIN materialization.generations g ON g.producing_attempt_id = a.attempt_id
        AND (g.tenant_id, g.object_name, g.incarnation_id, g.definition_revision)
            = (a.tenant_id, a.object_name, a.incarnation_id, a.definition_revision)
    JOIN materialization.events e ON e.event_type = 'ATTEMPT_RESERVED'
        AND e.attempt_id = a.attempt_id AND e.generation_id = g.generation_id
        AND (e.tenant_id, e.object_name, e.requesting_principal, e.effective_principal, e.occurred_at)
            = (a.tenant_id, a.object_name, a.requesting_principal, a.definer_principal, a.created_at)
    WHERE e.command_id IS NOT NULL AND btrim(e.command_id) <> ''
)
UPDATE materialization.attempts a SET command_id = e.command_id
FROM exact_reservation e WHERE e.attempt_id = a.attempt_id;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM materialization.attempts WHERE command_id IS NULL) THEN
        RAISE EXCEPTION 'materialization attempt has no unique exact original command receipt';
    END IF;
END $$;

ALTER TABLE materialization.attempts ALTER COLUMN command_id SET NOT NULL;
ALTER TABLE materialization.attempts ADD CONSTRAINT materialization_attempt_command_present
    CHECK (btrim(command_id) <> '');

-- The V72 trigger makes old publication receipts terminal. Freeze the command
-- rows for this transaction and enumerate the exact positively proven old/new
-- references before allowing only those specific normalization updates. The
-- ordinary immutable trigger remains in force and no session bypass is installed.
LOCK TABLE materialization.commands IN ACCESS EXCLUSIVE MODE;
CREATE TEMP TABLE v210_command_normalizations (
    tenant_id VARCHAR(255) NOT NULL,
    command_id VARCHAR(128) NOT NULL,
    created_at TIMESTAMPTZ(6) NOT NULL,
    old_reference TEXT NOT NULL,
    new_reference TEXT NOT NULL,
    PRIMARY KEY (tenant_id, command_id)
) ON COMMIT DROP;

-- Normalize only an already recorded original publication receipt whose
-- durable attempt, generation and original revision prove the same result.
-- A synthetic recovery key is not renamed or used to manufacture a receipt.
INSERT INTO pg_temp.v210_command_normalizations
SELECT c.tenant_id, c.command_id, c.created_at, c.result_reference, jsonb_build_object(
    'object', a.tenant_id || '/' || a.object_name,
    'incarnation', a.incarnation_id::text,
    'requesting', a.requesting_principal,
    'action', 'published',
    'admission', CASE WHEN a.trigger_kind = 'CREATION' THEN 'created' ELSE 'reserved' END,
    'trigger', a.trigger_kind,
    'attempt', a.attempt_id::text,
    'generation', g.generation_id::text,
    'revision', a.base_object_revision + 1,
    'base_revision', a.base_object_revision,
    'definition_revision', a.definition_revision
)::text
FROM materialization.attempts a
JOIN materialization.generations g ON g.producing_attempt_id = a.attempt_id
    AND (g.tenant_id, g.object_name, g.incarnation_id, g.definition_revision)
        = (a.tenant_id, a.object_name, a.incarnation_id, a.definition_revision)
JOIN materialization.commit_evidence e ON e.attempt_id = a.attempt_id AND e.tenant_id = a.tenant_id
JOIN materialization.commands c ON c.tenant_id = a.tenant_id AND c.command_id = a.command_id
WHERE a.state = 'PUBLISHED' AND a.trigger_kind IN ('CREATION', 'MANUAL', 'SCHEDULED')
    AND g.published_at IS NOT NULL
    AND g.state IN ('PUBLISHED', 'RETIRED', 'COLLECTED')
    AND c.result_reference::jsonb = jsonb_build_object(
        'object', a.tenant_id || '/' || a.object_name,
        'generation', g.generation_id::text,
        'revision', a.base_object_revision + 1);

-- Existing create/replace admission receipts can be completed only when
-- an exact original attempt proves the same admission and incarnation.
WITH exact_admission AS (
    SELECT DISTINCT a.tenant_id, a.command_id, a.object_name, a.incarnation_id,
        a.requesting_principal, a.base_object_revision, a.definition_revision,
        a.trigger_kind
    FROM materialization.attempts a
    WHERE a.trigger_kind IN ('CREATION', 'REPAIR')
), unique_admission AS (
    SELECT tenant_id, command_id
    FROM exact_admission GROUP BY tenant_id, command_id HAVING COUNT(*) = 1
)
INSERT INTO pg_temp.v210_command_normalizations
SELECT c.tenant_id, c.command_id, c.created_at, c.result_reference,
    (c.result_reference::jsonb || jsonb_build_object(
        'incarnation', a.incarnation_id::text,
        'admission', c.result_reference::jsonb->>'action',
        'requesting', a.requesting_principal,
        'trigger', a.trigger_kind,
        'base_revision', a.base_object_revision,
        'definition_revision', a.definition_revision
    ))::text
FROM exact_admission a
JOIN unique_admission u ON u.tenant_id = a.tenant_id AND u.command_id = a.command_id
JOIN materialization.commands c ON c.tenant_id = a.tenant_id AND c.command_id = a.command_id
WHERE c.result_reference::jsonb = jsonb_build_object(
        'object', a.tenant_id || '/' || a.object_name,
        'action', CASE WHEN a.trigger_kind = 'CREATION' THEN 'created' ELSE 'redefined' END,
        'revision', a.base_object_revision);

CREATE OR REPLACE FUNCTION materialization.validate_command_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'materialization commands are append-only';
    END IF;
    IF (NEW.tenant_id, NEW.command_id, NEW.created_at)
            IS DISTINCT FROM (OLD.tenant_id, OLD.command_id, OLD.created_at) THEN
        RAISE EXCEPTION 'materialization command identity is immutable';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_temp.v210_command_normalizations p
        WHERE (p.tenant_id, p.command_id, p.created_at, p.old_reference, p.new_reference)
            = (OLD.tenant_id, OLD.command_id, OLD.created_at, OLD.result_reference, NEW.result_reference)) THEN
        RAISE EXCEPTION 'command is not an exact V210 normalization';
    END IF;
    RETURN NEW;
END $$;

UPDATE materialization.commands c SET result_reference = p.new_reference
FROM pg_temp.v210_command_normalizations p
WHERE (c.tenant_id, c.command_id, c.created_at, c.result_reference)
    = (p.tenant_id, p.command_id, p.created_at, p.old_reference);

-- The permanent transition accepts only the exact typed admission and its
-- positively published attempt/generation. Neither a terminal receipt nor
-- an unrelated DDL receipt can be changed by this operation.
CREATE OR REPLACE FUNCTION materialization.validate_command_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    admitted JSONB;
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
            AND admitted = jsonb_build_object(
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

DROP TABLE pg_temp.v210_command_normalizations;

-- MANUAL/SCHEDULED had no pre-publication command row. Materialize only
-- the exact already-proven active reservation admission, never publication.
WITH unique_scope AS (
    SELECT tenant_id, command_id
    FROM materialization.attempts
    GROUP BY tenant_id, command_id
    HAVING COUNT(DISTINCT (object_name, incarnation_id, requesting_principal,
        trigger_kind, base_object_revision, definition_revision)) = 1
), unique_active AS (
    SELECT tenant_id, command_id
    FROM materialization.attempts
    WHERE state IN ('PREPARING', 'BUILDING', 'COMMITTED', 'QUARANTINED')
    GROUP BY tenant_id, command_id HAVING COUNT(*) = 1
)
INSERT INTO materialization.commands (tenant_id, command_id, result_reference, created_at)
SELECT a.tenant_id, a.command_id, jsonb_build_object(
    'object', a.tenant_id || '/' || a.object_name,
    'incarnation', a.incarnation_id::text,
    'requesting', a.requesting_principal,
    'action', 'reserved',
    'admission', 'reserved',
    'trigger', a.trigger_kind,
    'revision', a.base_object_revision,
    'base_revision', a.base_object_revision,
    'definition_revision', a.definition_revision
)::text, a.created_at
FROM materialization.attempts a
JOIN unique_scope s ON s.tenant_id = a.tenant_id AND s.command_id = a.command_id
JOIN unique_active u ON u.tenant_id = a.tenant_id AND u.command_id = a.command_id
WHERE a.state IN ('PREPARING', 'BUILDING', 'COMMITTED', 'QUARANTINED')
    AND a.trigger_kind IN ('MANUAL', 'SCHEDULED')
    AND NOT EXISTS (SELECT 1 FROM materialization.commands c
        WHERE c.tenant_id = a.tenant_id AND c.command_id = a.command_id);

-- Keep the exact current ownership, evidence, state and rename guards; add
-- the original command to the immutable attempt identity.
CREATE OR REPLACE FUNCTION materialization.validate_attempt()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    header materialization.objects%ROWTYPE;
    anchor execution_anchor%ROWTYPE;
    leader distributed_lease%ROWTYPE;
    base materialization.generations%ROWTYPE;
    legal BOOLEAN := FALSE;
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.state <> 'PREPARING' THEN
            RAISE EXCEPTION 'a materialization attempt must begin in PREPARING';
        END IF;
        SELECT * INTO header FROM materialization.objects o
            WHERE o.tenant_id = NEW.tenant_id AND o.object_name = NEW.object_name FOR SHARE;
        IF NOT FOUND OR header.incarnation_id <> NEW.incarnation_id
                OR header.definition_revision <> NEW.definition_revision
                OR header.revision <> NEW.base_object_revision
                OR header.state NOT IN ('CREATING', 'ACTIVE', 'SUSPENDED', 'FAILED') THEN
            RAISE EXCEPTION 'attempt does not match the current materialization head';
        END IF;
        IF NEW.refresh_kind = 'FULL' AND NEW.base_generation_id IS NOT NULL THEN
            RAISE EXCEPTION 'full refresh must not name a base generation';
        END IF;
        IF NEW.refresh_kind <> 'FULL' THEN
            SELECT * INTO base FROM materialization.generations g
                WHERE g.generation_id = NEW.base_generation_id;
            IF NOT FOUND OR (base.tenant_id, base.object_name, base.incarnation_id)
                    IS DISTINCT FROM (NEW.tenant_id, NEW.object_name, NEW.incarnation_id)
                    OR base.state <> 'PUBLISHED'
                    OR header.published_generation_id IS DISTINCT FROM base.generation_id THEN
                RAISE EXCEPTION 'incremental attempt requires the exact published base generation';
            END IF;
        END IF;
        SELECT * INTO anchor FROM execution_anchor a
            WHERE a.execution_id = NEW.execution_anchor FOR SHARE;
        IF NOT FOUND OR anchor.fencing_token <= 0
                OR anchor.expires_at < NEW.lease_expires_at
                OR anchor.expires_at <= clock_timestamp() THEN
            RAISE EXCEPTION 'attempt requires a live execution anchor covering its lease';
        END IF;
        SELECT * INTO leader FROM distributed_lease
            WHERE lease_key = 'coordinator_leader' FOR SHARE;
        IF NOT FOUND OR leader.epoch IS DISTINCT FROM NEW.control_epoch
                OR leader.expires_at <= clock_timestamp() THEN
            RAISE EXCEPTION 'attempt requires the current live coordinator control epoch';
        END IF;
        IF materialization.source_vector_hash(NEW.source_vector)
                IS DISTINCT FROM NEW.source_vector_hash THEN
            RAISE EXCEPTION 'attempt source vector hash does not match its canonical content';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'materialization attempts are immutable history';
    END IF;
    IF (NEW.attempt_id, NEW.tenant_id, NEW.incarnation_id,
            NEW.definition_revision, NEW.base_object_revision, NEW.base_generation_id, NEW.command_id,
            NEW.refresh_kind, NEW.source_vector, NEW.source_vector_hash, NEW.trigger_kind,
            NEW.requesting_principal, NEW.definer_principal, NEW.execution_anchor,
            NEW.control_epoch, NEW.lease_expires_at, NEW.candidate_catalog,
            NEW.candidate_schema, NEW.candidate_table, NEW.created_at)
            IS DISTINCT FROM
       (OLD.attempt_id, OLD.tenant_id, OLD.incarnation_id,
            OLD.definition_revision, OLD.base_object_revision, OLD.base_generation_id, OLD.command_id,
            OLD.refresh_kind, OLD.source_vector, OLD.source_vector_hash, OLD.trigger_kind,
            OLD.requesting_principal, OLD.definer_principal, OLD.execution_anchor,
            OLD.control_epoch, OLD.lease_expires_at, OLD.candidate_catalog,
            OLD.candidate_schema, OLD.candidate_table, OLD.created_at)
            OR (NEW.object_name IS DISTINCT FROM OLD.object_name
                AND current_setting('pangrova.materialization_rename', true)
                    IS DISTINCT FROM 'on') THEN
        RAISE EXCEPTION 'materialization attempt identity and candidate are immutable';
    END IF;
    IF NEW.state <> OLD.state THEN
        legal := CASE OLD.state
            WHEN 'PREPARING' THEN NEW.state IN ('BUILDING', 'FAILED', 'ABANDONED')
            WHEN 'BUILDING' THEN NEW.state IN ('COMMITTED', 'FAILED', 'ABANDONED', 'QUARANTINED')
            WHEN 'COMMITTED' THEN NEW.state IN ('PUBLISHED', 'QUARANTINED', 'SUPERSEDED', 'FAILED')
            WHEN 'QUARANTINED' THEN NEW.state IN ('COMMITTED', 'ABANDONED')
            ELSE FALSE END;
        IF NOT legal THEN
            RAISE EXCEPTION 'illegal materialization attempt transition % -> %', OLD.state, NEW.state;
        END IF;
    END IF;
    IF NEW.state IN ('COMMITTED', 'PUBLISHED')
            AND NOT EXISTS (SELECT 1 FROM materialization.commit_evidence e
                WHERE e.attempt_id = NEW.attempt_id) THEN
        RAISE EXCEPTION 'committed or published attempt requires exact commit evidence';
    END IF;
    IF NEW.state = 'PUBLISHED' AND OLD.state IS DISTINCT FROM 'PUBLISHED' THEN
        IF NOT EXISTS (SELECT 1 FROM materialization.generations g
                JOIN materialization.objects o
                    ON o.published_generation_id = g.generation_id
                WHERE g.producing_attempt_id = NEW.attempt_id
                    AND g.state = 'PUBLISHED'
                    AND o.tenant_id = NEW.tenant_id) THEN
            RAISE EXCEPTION 'published attempt must own the published generation of its head';
        END IF;
    END IF;
    IF NEW.state = 'FAILED' AND NEW.error_code IS NULL THEN
        RAISE EXCEPTION 'failed attempt requires an error code';
    END IF;
    IF NEW.updated_at < OLD.updated_at THEN
        RAISE EXCEPTION 'attempt update instant must not move backwards';
    END IF;
    RETURN NEW;
END $$;
