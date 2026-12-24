-- Original immutable recipe and lifecycle own this cursor. No second Dataset or publication owner.
ALTER TABLE training_dataset_lifecycle
    ADD COLUMN derived_media_authority_revision bigint,
    ADD COLUMN derived_media_authority_subject_sha256 varchar(64),
    ADD COLUMN derived_media_authority_generation bigint NOT NULL DEFAULT 0,
    ADD COLUMN derived_media_input_checked_pages integer NOT NULL DEFAULT 0,
    ADD COLUMN derived_media_predecessor_checked_pages integer NOT NULL DEFAULT 0,
    ADD COLUMN derived_media_managed_input_page integer NOT NULL DEFAULT -1,
    ADD CONSTRAINT chk_dataset_derived_media_authority CHECK (
        derived_media_input_checked_pages BETWEEN 0 AND 12500000
        AND derived_media_predecessor_checked_pages BETWEEN 0 AND 12500000
        AND derived_media_managed_input_page>=-1
        AND derived_media_managed_input_page<derived_media_input_checked_pages
        AND ((derived_media_authority_generation=0 AND derived_media_authority_revision IS NULL
                AND derived_media_authority_subject_sha256 IS NULL AND derived_media_input_checked_pages=0
                AND derived_media_predecessor_checked_pages=0 AND derived_media_managed_input_page=-1)
            OR (derived_media_authority_generation>0 AND derived_media_authority_revision>0
                AND derived_media_authority_revision IS NOT NULL
                AND derived_media_authority_subject_sha256 IS NOT NULL
                AND derived_media_authority_subject_sha256 ~ '^[a-f0-9]{64}$')));

-- The original output root carries the initial publication authorization receipt. Later
-- reauthorization may advance its lifecycle cursor but never rewrites this historical evidence.
ALTER TABLE training_dataset_external_media_roots
    ADD COLUMN derived_authorization_revision bigint,
    ADD COLUMN derived_authorization_subject_sha256 varchar(64),
    ADD COLUMN derived_authorization_generation bigint,
    ADD CONSTRAINT chk_dataset_derived_media_root_authority CHECK (
        (derived_authorization_revision IS NULL AND derived_authorization_subject_sha256 IS NULL
            AND derived_authorization_generation IS NULL)
        OR (derivation_recipe_sha256 IS NOT NULL AND derived_authorization_revision>0
            AND derived_authorization_revision IS NOT NULL AND derived_authorization_generation>0
            AND derived_authorization_generation IS NOT NULL AND derived_authorization_subject_sha256 IS NOT NULL
            AND derived_authorization_subject_sha256 ~ '^[a-f0-9]{64}$'));

-- The immutable source root metadata identifies the complete required page roster.
-- V395 still validates exact manifest, root, retention and ownership; this selector never grants access.
CREATE FUNCTION dataset_derived_paged_count(owner_tenant text, source_ref jsonb) RETURNS integer
    LANGUAGE plpgsql STABLE AS $$
DECLARE total integer;
BEGIN
    IF source_ref IS NULL OR source_ref='null'::jsonb THEN RETURN 0; END IF;
    SELECT CASE WHEN r.page_merkle_sha256 IS NULL THEN 0
        ELSE ((r.proof_metadata->>'memberCount')::integer+7)/8 END INTO total
        FROM training_dataset_external_media_roots r
        JOIN training_dataset_lifecycle l USING(tenant_id,catalog_name,schema_name,dataset_name,version)
        WHERE r.tenant_id=owner_tenant AND r.catalog_name=source_ref->>'catalog'
            AND r.schema_name=source_ref->>'schema' AND r.dataset_name=source_ref->>'dataset'
            AND r.version::text=source_ref->>'version';
    RETURN COALESCE(total,0);
END $$;

CREATE FUNCTION guard_dataset_derived_media_authority_progress() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE current_revision bigint;
DECLARE recipe jsonb;
DECLARE input_count integer;
DECLARE prior_count integer;
DECLARE source_ref jsonb;
DECLARE source_ordinal integer;
DECLARE source_role text;
DECLARE has_managed boolean;
DECLARE next_managed integer;
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.derived_media_authority_generation<>0 THEN
            RAISE EXCEPTION 'Derived authorization witness must originate from current original owner';
        END IF;
        RETURN NEW;
    END IF;
    IF (NEW.derived_media_authority_revision,NEW.derived_media_authority_subject_sha256,
            NEW.derived_media_authority_generation,NEW.derived_media_input_checked_pages,
            NEW.derived_media_predecessor_checked_pages,NEW.derived_media_managed_input_page)
        IS NOT DISTINCT FROM (OLD.derived_media_authority_revision,OLD.derived_media_authority_subject_sha256,
            OLD.derived_media_authority_generation,OLD.derived_media_input_checked_pages,
            OLD.derived_media_predecessor_checked_pages,OLD.derived_media_managed_input_page) THEN RETURN NEW; END IF;
    SELECT revision INTO STRICT current_revision FROM pangrova_authorization_revision WHERE singleton;
    SELECT v.definition_json->'external_media_derivation' INTO STRICT recipe FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    IF recipe IS NULL OR NEW.state NOT IN ('PUBLISHING','PUBLISHED') OR NEW.pin_state<>'PINNED'
        OR (NEW.state='PUBLISHED' AND NOT EXISTS(SELECT 1 FROM training_dataset_external_media_roots r
            WHERE (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
                =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
                AND r.derivation_recipe_sha256 IS NOT NULL))
        OR NEW.derived_media_authority_revision IS DISTINCT FROM current_revision THEN
        RAISE EXCEPTION 'Derived authorization requires its current original publishing owner';
    END IF;
    input_count:=dataset_derived_paged_count(NEW.tenant_id,recipe->'original');
    prior_count:=dataset_derived_paged_count(NEW.tenant_id,recipe->'supersedes');
    IF input_count+prior_count=0 THEN RAISE EXCEPTION 'No original paged derived media authority'; END IF;
    IF (NEW.derived_media_authority_revision,NEW.derived_media_authority_subject_sha256)
        IS DISTINCT FROM (OLD.derived_media_authority_revision,OLD.derived_media_authority_subject_sha256) THEN
        IF NEW.derived_media_authority_generation<>OLD.derived_media_authority_generation+1
            OR NEW.derived_media_input_checked_pages<>0 OR NEW.derived_media_predecessor_checked_pages<>0
            OR NEW.derived_media_managed_input_page<>-1
            OR current_setting('pangrova.derived_media_authority_begin',TRUE) IS DISTINCT FROM
                concat(current_revision,':',NEW.derived_media_authority_subject_sha256) THEN
            RAISE EXCEPTION 'Only current original authority can restart derived Stage checks';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.derived_media_authority_generation<>OLD.derived_media_authority_generation THEN
        RAISE EXCEPTION 'Derived Stage check changed its original authorization generation';
    END IF;
    IF OLD.derived_media_input_checked_pages<input_count THEN
        source_ref:=recipe->'original'; source_ordinal:=OLD.derived_media_input_checked_pages; source_role:='INPUT';
        IF NEW.derived_media_input_checked_pages<>source_ordinal+1 OR NEW.derived_media_predecessor_checked_pages<>0 THEN
            RAISE EXCEPTION 'Derived Stage authority must check the next original input page';
        END IF;
    ELSIF OLD.derived_media_predecessor_checked_pages<prior_count THEN
        source_ref:=recipe->'supersedes'; source_ordinal:=OLD.derived_media_predecessor_checked_pages;
        source_role:='PREDECESSOR';
        IF NEW.derived_media_input_checked_pages<>input_count
            OR NEW.derived_media_predecessor_checked_pages<>source_ordinal+1 THEN
            RAISE EXCEPTION 'Derived Stage authority must check the next original predecessor page';
        END IF;
    ELSE RAISE EXCEPTION 'Derived source authority roster already complete'; END IF;
    SELECT COALESCE(p.declaration->'managedPublications'<>'{}'::jsonb,FALSE) INTO has_managed
        FROM training_dataset_external_media_pages p
        WHERE p.tenant_id=NEW.tenant_id AND p.catalog_name=source_ref->>'catalog'
            AND p.schema_name=source_ref->>'schema' AND p.dataset_name=source_ref->>'dataset'
            AND p.version::text=source_ref->>'version' AND p.ordinal=source_ordinal
            AND p.members IS NOT NULL AND p.page_sha256 IS NOT NULL AND p.declaration_wire IS NOT NULL;
    next_managed:=CASE WHEN source_role='INPUT' AND OLD.derived_media_managed_input_page<0 AND has_managed
        THEN source_ordinal ELSE OLD.derived_media_managed_input_page END;
    IF has_managed IS NULL OR NEW.derived_media_managed_input_page<>next_managed
        OR current_setting('pangrova.derived_media_authority_ack',TRUE) IS DISTINCT FROM
            concat(current_revision,':',NEW.derived_media_authority_subject_sha256,':',
                NEW.derived_media_authority_generation,':',source_role,':',source_ordinal) THEN
        RAISE EXCEPTION 'Derived Stage check must identify the independently verified original source page';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_dataset_derived_media_authority_progress
    BEFORE INSERT OR UPDATE OF derived_media_authority_revision,derived_media_authority_subject_sha256,
    derived_media_authority_generation,derived_media_input_checked_pages,derived_media_predecessor_checked_pages,
    derived_media_managed_input_page ON training_dataset_lifecycle
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_derived_media_authority_progress();

-- Do not allow an older binary or a direct root insert to bypass same-epoch full source coverage.
CREATE FUNCTION guard_dataset_derived_paged_source_root() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE recipe jsonb;
DECLARE input_count integer;
DECLARE prior_count integer;
DECLARE sealed_revision bigint;
DECLARE sealed_subject varchar(64);
DECLARE sealed_generation bigint;
BEGIN
    IF NEW.derived_authorization_revision IS NOT NULL OR NEW.derived_authorization_subject_sha256 IS NOT NULL
        OR NEW.derived_authorization_generation IS NOT NULL THEN
        RAISE EXCEPTION 'Derived media root authorization may only originate from the exact checked owner';
    END IF;
    SELECT v.definition_json->'external_media_derivation' INTO STRICT recipe FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    IF recipe IS NULL THEN RETURN NEW; END IF;
    input_count:=dataset_derived_paged_count(NEW.tenant_id,recipe->'original');
    prior_count:=dataset_derived_paged_count(NEW.tenant_id,recipe->'supersedes');
    IF input_count+prior_count=0 THEN RETURN NEW; END IF;
    PERFORM pg_advisory_xact_lock_shared(207578817,1);
    SELECT l.derived_media_authority_revision,l.derived_media_authority_subject_sha256,
        l.derived_media_authority_generation INTO sealed_revision,sealed_subject,sealed_generation
        FROM training_dataset_lifecycle l JOIN pangrova_authorization_revision a ON a.singleton
        WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND l.state='PUBLISHING' AND l.pin_state='PINNED'
            AND l.derived_media_authority_revision=a.revision
            AND l.derived_media_input_checked_pages=input_count
            AND l.derived_media_predecessor_checked_pages=prior_count
            AND current_setting('pangrova.derived_media_authority_seal',TRUE)=concat(a.revision,':',
                l.derived_media_authority_subject_sha256,':',l.derived_media_authority_generation)
        FOR UPDATE OF l;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Derived Dataset requires complete current original paged source authorization';
    END IF;
    NEW.derived_authorization_revision:=sealed_revision;
    NEW.derived_authorization_subject_sha256:=sealed_subject;
    NEW.derived_authorization_generation:=sealed_generation;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_dataset_derived_paged_source_root BEFORE INSERT ON training_dataset_external_media_roots
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_derived_paged_source_root();

CREATE FUNCTION require_dataset_derived_paged_current_authorization() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE recipe jsonb;
DECLARE input_count integer;
DECLARE prior_count integer;
BEGIN
    IF NEW.state<>'PUBLISHED' OR OLD.state='PUBLISHED' THEN RETURN NEW; END IF;
    SELECT v.definition_json->'external_media_derivation' INTO STRICT recipe FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    IF recipe IS NULL THEN RETURN NEW; END IF;
    input_count:=dataset_derived_paged_count(NEW.tenant_id,recipe->'original');
    prior_count:=dataset_derived_paged_count(NEW.tenant_id,recipe->'supersedes');
    IF input_count+prior_count=0 THEN RETURN NEW; END IF;
    PERFORM pg_advisory_xact_lock_shared(207578817,1);
    IF NOT EXISTS(SELECT 1 FROM training_dataset_external_media_roots r
        JOIN pangrova_authorization_revision a ON a.singleton
        WHERE (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND r.derived_authorization_revision=NEW.derived_media_authority_revision
            AND r.derived_authorization_revision=a.revision
            AND r.derived_authorization_subject_sha256=NEW.derived_media_authority_subject_sha256
            AND r.derived_authorization_generation=NEW.derived_media_authority_generation
            AND NEW.derived_media_input_checked_pages=input_count
            AND NEW.derived_media_predecessor_checked_pages=prior_count
            AND current_setting('pangrova.derived_media_authority_seal',TRUE)=concat(a.revision,':',
                NEW.derived_media_authority_subject_sha256,':',NEW.derived_media_authority_generation)) THEN
        RAISE EXCEPTION 'Derived publication requires original current authorization receipt';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER require_dataset_derived_paged_current_authorization BEFORE UPDATE OF state ON training_dataset_lifecycle
    FOR EACH ROW EXECUTE FUNCTION require_dataset_derived_paged_current_authorization();
