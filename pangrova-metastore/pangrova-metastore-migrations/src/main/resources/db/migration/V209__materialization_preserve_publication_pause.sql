-- Publication advances the committed head without implicitly resuming an
-- explicitly suspended materialization. All previous exact header, definition,
-- generation, evidence, identity and registry epoch guards remain authoritative.
CREATE OR REPLACE FUNCTION materialization.validate_object_header()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    generation materialization.generations%ROWTYPE;
    legal BOOLEAN := FALSE;
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.revision <> 0 OR NEW.definition_revision <> 1
                OR NEW.published_generation_id IS NOT NULL
                OR NEW.state NOT IN ('CREATING', 'SUSPENDED')
                OR NEW.security_mode <> 'DEFINER' THEN
            RAISE EXCEPTION 'a materialization object must be created without a published generation';
        END IF;
        INSERT INTO materialization.registry_epochs (tenant_id, epoch) VALUES (NEW.tenant_id, 1)
            ON CONFLICT (tenant_id) DO UPDATE SET epoch = materialization.registry_epochs.epoch + 1;
        RETURN NEW;
    END IF;
    IF current_setting('pangrova.materialization_reclaim', true) = 'on'
            AND OLD.state = 'DROPPED'
            AND NEW.state = 'CREATING'
            AND NEW.tenant_id = OLD.tenant_id
            AND NEW.object_name = OLD.object_name
            AND NEW.revision = 0
            AND NEW.definition_revision = 1
            AND NEW.published_generation_id IS NULL
            AND NEW.incarnation_id IS DISTINCT FROM OLD.incarnation_id THEN
        INSERT INTO materialization.registry_epochs (tenant_id, epoch) VALUES (NEW.tenant_id, 1)
            ON CONFLICT (tenant_id) DO UPDATE SET epoch = materialization.registry_epochs.epoch + 1;
        RETURN NEW;
    END IF;
    IF NEW.tenant_id IS DISTINCT FROM OLD.tenant_id
            OR NEW.object_kind IS DISTINCT FROM OLD.object_kind
            OR NEW.incarnation_id IS DISTINCT FROM OLD.incarnation_id
            OR NEW.created_at IS DISTINCT FROM OLD.created_at
            OR (NEW.object_name IS DISTINCT FROM OLD.object_name
                AND current_setting('pangrova.materialization_rename', true)
                    IS DISTINCT FROM 'on') THEN
        RAISE EXCEPTION 'materialization object identity is immutable';
    END IF;
    IF NEW.revision <> OLD.revision + 1 THEN
        RAISE EXCEPTION 'materialization object revision must advance exactly one';
    END IF;
    IF NEW.definition_revision NOT IN (OLD.definition_revision, OLD.definition_revision + 1) THEN
        RAISE EXCEPTION 'materialization definition revision must stay or advance exactly one';
    END IF;
    IF NEW.definition_revision = OLD.definition_revision + 1 AND NOT EXISTS (
            SELECT 1 FROM materialization.definition_revisions d
            WHERE d.tenant_id = NEW.tenant_id AND d.object_name = NEW.object_name
                AND d.revision = NEW.definition_revision) THEN
        RAISE EXCEPTION 'materialization definition revision % is not recorded', NEW.definition_revision;
    END IF;
    IF NEW.state <> OLD.state THEN
        legal := CASE OLD.state
            WHEN 'CREATING' THEN NEW.state IN ('ACTIVE', 'FAILED', 'DROPPING')
            WHEN 'ACTIVE' THEN NEW.state IN ('SUSPENDED', 'FAILED', 'DROPPING')
            WHEN 'SUSPENDED' THEN NEW.state IN ('ACTIVE', 'DROPPING')
            WHEN 'FAILED' THEN NEW.state IN ('ACTIVE', 'DROPPING')
            WHEN 'DROPPING' THEN NEW.state = 'DROPPED'
            ELSE FALSE END;
        IF NOT legal THEN
            RAISE EXCEPTION 'illegal materialization object transition % -> %', OLD.state, NEW.state;
        END IF;
    END IF;
    IF NEW.published_generation_id IS DISTINCT FROM OLD.published_generation_id THEN
        IF NEW.published_generation_id IS NULL THEN
            IF NEW.state NOT IN ('DROPPING', 'DROPPED') THEN
                RAISE EXCEPTION 'published generation can only be cleared while dropping';
            END IF;
        ELSE
            SELECT * INTO generation FROM materialization.generations g
                WHERE g.generation_id = NEW.published_generation_id;
            IF NOT FOUND OR (generation.tenant_id, generation.object_name, generation.incarnation_id)
                    IS DISTINCT FROM (NEW.tenant_id, NEW.object_name, NEW.incarnation_id)
                    OR generation.definition_revision <> NEW.definition_revision
                    OR generation.state NOT IN ('COMMITTED', 'PUBLISHED')
                    OR NOT EXISTS (SELECT 1 FROM materialization.commit_evidence e
                        WHERE e.attempt_id = generation.producing_attempt_id) THEN
                RAISE EXCEPTION 'published generation must be the exact committed generation of this head';
            END IF;
            IF NOT EXISTS (SELECT 1 FROM materialization.attempts a
                    WHERE a.attempt_id = generation.producing_attempt_id
                        AND (a.tenant_id, a.object_name, a.incarnation_id, a.definition_revision)
                            = (NEW.tenant_id, NEW.object_name, NEW.incarnation_id, NEW.definition_revision)
                        AND a.base_object_revision = OLD.revision
                        AND a.state = 'COMMITTED' FOR SHARE) THEN
                RAISE EXCEPTION 'publication must use the original committed attempt head revision';
            END IF;
            IF NEW.state IS DISTINCT FROM
                    (CASE WHEN OLD.state='SUSPENDED' THEN 'SUSPENDED' ELSE 'ACTIVE' END) THEN
                RAISE EXCEPTION 'publication must preserve an explicitly suspended object';
            END IF;
        END IF;
    END IF;
    IF NEW.state = 'ACTIVE' AND NEW.published_generation_id IS NULL THEN
        RAISE EXCEPTION 'an active materialization requires a published generation';
    END IF;
    IF NEW.refresh_mode = 'FULL' AND NEW.incremental_strategy IS NOT NULL THEN
        RAISE EXCEPTION 'full refresh mode cannot carry an incremental strategy';
    END IF;
    INSERT INTO materialization.registry_epochs (tenant_id, epoch) VALUES (NEW.tenant_id, 1)
        ON CONFLICT (tenant_id) DO UPDATE SET epoch = materialization.registry_epochs.epoch + 1;
    RETURN NEW;
END $$;

-- The generation transition follows the same exact published-head visibility rule.
CREATE OR REPLACE FUNCTION materialization.validate_generation()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    attempt materialization.attempts%ROWTYPE;
    base materialization.generations%ROWTYPE;
    header materialization.objects%ROWTYPE;
    legal BOOLEAN := FALSE;
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.state <> 'CANDIDATE' THEN
            RAISE EXCEPTION 'a generation must begin as a candidate';
        END IF;
        SELECT * INTO attempt FROM materialization.attempts a
            WHERE a.attempt_id = NEW.producing_attempt_id FOR SHARE;
        IF NOT FOUND OR (attempt.tenant_id, attempt.object_name, attempt.incarnation_id,
                attempt.definition_revision, attempt.candidate_catalog, attempt.candidate_schema,
                attempt.candidate_table)
                IS DISTINCT FROM
               (NEW.tenant_id, NEW.object_name, NEW.incarnation_id, NEW.definition_revision,
                NEW.physical_catalog, NEW.physical_schema, NEW.physical_table)
                OR attempt.state NOT IN ('PREPARING', 'BUILDING') THEN
            RAISE EXCEPTION 'generation must be the candidate of its exact reserved attempt';
        END IF;
        IF NEW.refresh_kind = 'FULL' AND NEW.base_generation_id IS NOT NULL THEN
            RAISE EXCEPTION 'full generation must not name a base generation';
        END IF;
        IF NEW.refresh_kind <> 'FULL' THEN
            SELECT * INTO base FROM materialization.generations g
                WHERE g.generation_id = NEW.base_generation_id;
            IF NOT FOUND OR (base.tenant_id, base.object_name, base.incarnation_id)
                    IS DISTINCT FROM (NEW.tenant_id, NEW.object_name, NEW.incarnation_id)
                    OR base.state <> 'PUBLISHED' THEN
                RAISE EXCEPTION 'incremental generation requires a published base generation';
            END IF;
        END IF;
        IF materialization.source_vector_hash(NEW.source_vector)
                IS DISTINCT FROM NEW.source_vector_hash THEN
            RAISE EXCEPTION 'generation source vector hash does not match its canonical content';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'materialization generations are retained until collected';
    END IF;
    IF (NEW.generation_id, NEW.tenant_id, NEW.incarnation_id,
            NEW.definition_revision, NEW.producing_attempt_id, NEW.base_generation_id,
            NEW.physical_catalog, NEW.physical_schema, NEW.physical_table,
            NEW.refresh_kind, NEW.source_vector, NEW.source_vector_hash, NEW.created_at)
            IS DISTINCT FROM
       (OLD.generation_id, OLD.tenant_id, OLD.incarnation_id,
            OLD.definition_revision, OLD.producing_attempt_id, OLD.base_generation_id,
            OLD.physical_catalog, OLD.physical_schema, OLD.physical_table,
            OLD.refresh_kind, OLD.source_vector, OLD.source_vector_hash, OLD.created_at)
            OR (NEW.object_name IS DISTINCT FROM OLD.object_name
                AND current_setting('pangrova.materialization_rename', true)
                    IS DISTINCT FROM 'on') THEN
        RAISE EXCEPTION 'materialization generation identity is immutable';
    END IF;
    IF NEW.state <> OLD.state THEN
        legal := CASE OLD.state
            WHEN 'CANDIDATE' THEN NEW.state IN ('COMMITTED', 'QUARANTINED', 'COLLECTED')
            WHEN 'COMMITTED' THEN NEW.state IN ('PUBLISHED', 'QUARANTINED', 'COLLECTED')
            WHEN 'PUBLISHED' THEN NEW.state = 'RETIRED'
            WHEN 'RETIRED' THEN NEW.state = 'COLLECTED'
            WHEN 'QUARANTINED' THEN NEW.state IN ('COMMITTED', 'COLLECTED')
            ELSE FALSE END;
        IF NOT legal THEN
            RAISE EXCEPTION 'illegal materialization generation transition % -> %', OLD.state, NEW.state;
        END IF;
    END IF;
    IF NEW.state = 'COLLECTED' AND OLD.state IN ('CANDIDATE', 'COMMITTED')
            AND NOT EXISTS (SELECT 1 FROM materialization.attempts a
                WHERE a.attempt_id = NEW.producing_attempt_id
                AND a.state IN ('FAILED', 'ABANDONED', 'SUPERSEDED')) THEN
        RAISE EXCEPTION 'unpublished generation can only be collected after its attempt is terminal';
    END IF;
    IF NEW.state IN ('COMMITTED', 'PUBLISHED')
            AND NOT EXISTS (SELECT 1 FROM materialization.commit_evidence e
                WHERE e.attempt_id = NEW.producing_attempt_id) THEN
        RAISE EXCEPTION 'committed or published generation requires exact commit evidence';
    END IF;
    IF NEW.state = 'PUBLISHED' THEN
        IF NEW.published_at IS NULL THEN
            RAISE EXCEPTION 'published generation requires a publication instant';
        END IF;
        SELECT * INTO header FROM materialization.objects o
            WHERE o.tenant_id = NEW.tenant_id AND o.object_name = NEW.object_name FOR SHARE;
        IF NOT FOUND OR header.published_generation_id IS DISTINCT FROM NEW.generation_id
                OR header.state NOT IN ('ACTIVE', 'SUSPENDED') THEN
            RAISE EXCEPTION 'generation can only be published through its exact object head';
        END IF;
    END IF;
    IF NEW.state = 'COLLECTED' AND EXISTS (
            SELECT 1 FROM materialization.reader_pins p
            WHERE p.generation_id = NEW.generation_id
              AND p.expires_at > clock_timestamp()) THEN
        RAISE EXCEPTION 'generation with live reader pins cannot be collected';
    END IF;
    RETURN NEW;
END $$;
