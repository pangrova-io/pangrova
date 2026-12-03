-- A private singleton is explicit, never inferred from one source, its format or a historical receipt.
-- Existing ordinary and multi-member definitions retain their original purpose and digest bytes.
ALTER TABLE training_dataset_lifecycle
    ADD COLUMN private_singleton_qualification BOOLEAN NOT NULL DEFAULT FALSE,
    ADD CONSTRAINT dataset_private_singleton_shape CHECK (
        NOT private_singleton_qualification OR
        (source_format='PAIMON' AND read_strategy='SNAPSHOT' AND state<>'PUBLISHED'
            AND job_id IS NULL AND snapshot_manifest_sha256 IS NULL
            AND snapshot_source_identity IS NULL AND snapshot_published_at IS NULL));

CREATE FUNCTION dataset_guard_private_singleton_mode() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.private_singleton_qualification IS DISTINCT FROM OLD.private_singleton_qualification THEN
        RAISE EXCEPTION 'Private singleton qualification mode is immutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER dataset_private_singleton_mode_guard
    BEFORE UPDATE OF private_singleton_qualification ON training_dataset_lifecycle
    FOR EACH ROW EXECUTE FUNCTION dataset_guard_private_singleton_mode();

-- Share the existing accepted authority and owner. No token reconstruction, current-name lookup or new ledger.
CREATE FUNCTION dataset_private_singleton_accepted(p training_dataset_lifecycle, require_active_owner BOOLEAN)
RETURNS BOOLEAN LANGUAGE SQL STABLE AS $$
    SELECT EXISTS (
        SELECT 1 FROM dataset_source_retention_members m
        JOIN paimon_accepted_publication_inventory a
          ON a.tenant_id=m.tenant_id AND a.table_uuid::text=m.source_uuid
         AND a.selected_snapshot::text=m.source_snapshot AND a.table_root=m.source_location
         AND a.schema_fingerprint=m.source_schema_fingerprint
         AND a.catalog_name || '.' || a.schema_name || '.' || a.table_name=m.source_id
        JOIN paimon_catalog_initial_schemas seed
          ON seed.table_uuid=a.table_uuid AND seed.branch=a.branch
         AND seed.schema_fingerprint=a.schema_fingerprint
        JOIN catalog_descriptor_revisions d
          ON d.name=a.catalog_name AND d.incarnation_id=a.catalog_incarnation AND d.revision=a.catalog_revision
        WHERE (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)=
              (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
          AND m.ordinal=0 AND m.source_format='PAIMON'
          AND d.deployment_use='PRIVATE_RETAINED_METADATA'
          AND (NOT require_active_owner OR EXISTS (
              SELECT 1 FROM paimon_retained_publication_owners o
              WHERE o.tenant_id=m.tenant_id AND o.owner_id=m.pin_owner
                AND o.fingerprint=a.fingerprint AND o.revoked_at IS NULL))
    )
$$;

-- Keep the current complete member projection and retirement proof, including all original counts.
CREATE OR REPLACE FUNCTION dataset_require_member_projection(p training_dataset_lifecycle)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE members INTEGER; absent_count INTEGER; intended_count INTEGER; pinned_count INTEGER;
        releasing_count INTEGER; released_count INTEGER; highest_ordinal INTEGER; observed JSONB; expected JSONB;
BEGIN
    SELECT count(*),count(*) FILTER (WHERE pin_state='ABSENT'),
        count(*) FILTER (WHERE pin_state='INTENDED'),count(*) FILTER (WHERE pin_state='PINNED'),
        count(*) FILTER (WHERE pin_state='RELEASING' AND release_claim_id IS NOT NULL),
        count(*) FILTER (WHERE pin_state='RELEASED' AND release_ack_at IS NOT NULL),
        max(ordinal),jsonb_object_agg(source_id,source_snapshot)
        INTO members,absent_count,intended_count,pinned_count,releasing_count,released_count,highest_ordinal,observed
        FROM dataset_source_retention_members m WHERE
        (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)=
        (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version);
    SELECT definition_json->'source_snapshots' INTO expected FROM training_dataset_versions v WHERE
        (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)=
        (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version);
    IF members<1 OR members>16 OR highest_ordinal<>members-1 OR observed IS DISTINCT FROM expected
        OR NOT EXISTS (
        SELECT 1 FROM dataset_source_retention_members m WHERE
        (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)=
        (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
        AND m.ordinal=0 AND
        (m.source_id,m.source_snapshot,m.source_format,m.source_uuid,m.source_location,
         m.source_schema_fingerprint,m.source_catalog_sha256,m.pin_owner)=
        (p.source_id,p.source_snapshot,p.source_format,p.source_uuid,p.source_location,
         p.source_schema_fingerprint,p.source_catalog_sha256,p.pin_owner)) THEN
        RAISE EXCEPTION 'Dataset has no complete enrolled primary source';
    END IF;
    IF p.private_singleton_qualification AND (members<>1 OR NOT dataset_private_singleton_accepted(p,FALSE)) THEN
        RAISE EXCEPTION 'Private singleton qualification requires its one original accepted private source';
    END IF;
    IF members>1 AND (p.state='PUBLISHED' OR p.job_id IS NOT NULL OR p.snapshot_source_identity IS NOT NULL) THEN
        RAISE EXCEPTION 'Dataset lifecycle requires complete member proof; multi-source reads not qualified';
    END IF;
    IF p.snapshot_source_identity IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM dataset_source_retention_members m WHERE
        (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)=
        (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
        AND m.ordinal=0 AND m.source_identity=p.snapshot_source_identity) THEN
        RAISE EXCEPTION 'Dataset snapshot publication differs from enrolled source identity';
    END IF;
    IF NOT (CASE p.pin_state
        WHEN 'ABSENT' THEN absent_count=members
        WHEN 'INTENDED' THEN intended_count>0 AND intended_count+pinned_count=members
        WHEN 'PINNED' THEN pinned_count=members
        WHEN 'RELEASING' THEN p.state='RETIRING' AND releasing_count>0
            AND releasing_count+released_count=members
        WHEN 'RELEASED' THEN released_count=members
        ELSE FALSE END) THEN
        RAISE EXCEPTION 'Dataset lifecycle requires complete member proof; multi-source reads not qualified';
    END IF;
END $$;

-- Preserve every old multi-member receipt. Only a locked positive singleton definition can record one member.
ALTER TABLE dataset_snapshot_qualifications
    DROP CONSTRAINT dataset_snapshot_qualifications_member_count_check,
    ADD CONSTRAINT dataset_snapshot_qualifications_member_count_check CHECK (member_count BETWEEN 1 AND 16);

CREATE OR REPLACE FUNCTION dataset_guard_snapshot_qualification() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE parent training_dataset_lifecycle%ROWTYPE; member_count INTEGER; pinned_count INTEGER;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'Dataset snapshot qualification is immutable';
    END IF;
    SELECT * INTO parent FROM training_dataset_lifecycle WHERE
        (tenant_id,catalog_name,schema_name,dataset_name,version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) FOR UPDATE;
    SELECT count(*),count(*) FILTER (WHERE pin_state='PINNED') INTO member_count,pinned_count
        FROM dataset_source_retention_members WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    IF parent.state IS DISTINCT FROM 'PUBLISHING' OR parent.pin_state IS DISTINCT FROM 'PINNED'
        OR parent.read_strategy IS DISTINCT FROM 'SNAPSHOT' OR parent.snapshot_manifest_sha256 IS NOT NULL
        OR parent.retention_until<=NEW.planned_at OR member_count<>NEW.member_count OR pinned_count<>member_count
        OR parent.private_singleton_qualification IS DISTINCT FROM (NEW.member_count=1)
        OR (parent.private_singleton_qualification AND NOT dataset_private_singleton_accepted(parent,TRUE)) THEN
        RAISE EXCEPTION 'Dataset qualification requires a live complete retained candidate';
    END IF;
    RETURN NEW;
END $$;

-- The existing metadata-only lease and actual query drain are unchanged; no public route for the positive mode.
CREATE OR REPLACE FUNCTION dataset_guard_qualification_read() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE parent training_dataset_lifecycle%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN
        IF OLD.read_purpose='QUALIFICATION' THEN RAISE EXCEPTION 'Qualification read receipt is immutable'; END IF;
        RETURN OLD;
    END IF;
    IF NEW.read_purpose='PUBLIC' AND EXISTS (SELECT 1 FROM training_dataset_lifecycle p WHERE
        (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
        AND p.private_singleton_qualification) THEN
        RAISE EXCEPTION 'Private singleton qualification has no public read route';
    END IF;
    IF TG_OP='UPDATE' THEN
        IF OLD.read_purpose='PUBLIC' AND NEW.read_purpose='PUBLIC' THEN RETURN NEW; END IF;
        IF OLD.read_purpose IS DISTINCT FROM NEW.read_purpose
            OR ROW(OLD.tenant_id,OLD.read_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,
                OLD.generation,OLD.read_strategy,OLD.manifest_sha256,OLD.qualification_manifest_sha256,
                OLD.principal,OLD.range_start,OLD.range_stop,OLD.projection_json,OLD.worker_id,OLD.worker_incarnation,
                OLD.owner_id,OLD.owner_incarnation,OLD.owner_fence,OLD.expires_at,OLD.created_at)
                IS DISTINCT FROM ROW(NEW.tenant_id,NEW.read_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,
                NEW.generation,NEW.read_strategy,NEW.manifest_sha256,NEW.qualification_manifest_sha256,
                NEW.principal,NEW.range_start,NEW.range_stop,NEW.projection_json,NEW.worker_id,NEW.worker_incarnation,
                NEW.owner_id,NEW.owner_incarnation,NEW.owner_fence,NEW.expires_at,NEW.created_at) THEN
            RAISE EXCEPTION 'Qualification read identity is immutable';
        END IF;
        IF (OLD.state='DRAINED' AND NEW IS DISTINCT FROM OLD)
            OR (OLD.state='CLOSING' AND NEW.state='PREPARING') OR NEW.state='ACTIVE' THEN
            RAISE EXCEPTION 'Qualification read has no active data route or terminal reversal';
        END IF;
        IF NEW.state='DRAINED' AND OLD.state<>'DRAINED'
            AND (EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=NEW.read_id)
                OR EXISTS (SELECT 1 FROM tenant_concurrency_queries q
                    WHERE q.query_id=NEW.read_id AND q.execution_bound)) THEN
            RAISE EXCEPTION 'Qualification read requires actual whole-query retirement';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.read_purpose='PUBLIC' THEN
        IF (SELECT count(*) FROM dataset_source_retention_members WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version))>1 THEN
            RAISE EXCEPTION 'Dataset multi-source public reads not qualified';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO parent FROM training_dataset_lifecycle WHERE
        (tenant_id,catalog_name,schema_name,dataset_name,version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) FOR UPDATE;
    IF parent.state IS DISTINCT FROM 'PUBLISHING' OR parent.pin_state IS DISTINCT FROM 'PINNED'
        OR parent.read_strategy IS DISTINCT FROM 'SNAPSHOT' OR parent.snapshot_manifest_sha256 IS NOT NULL
        OR parent.publication_principal IS DISTINCT FROM NEW.principal OR parent.columns_json IS DISTINCT FROM NEW.projection_json
        OR NEW.expires_at>parent.retention_until OR NEW.state<>'PREPARING'
        OR (parent.private_singleton_qualification AND NOT dataset_private_singleton_accepted(parent,TRUE))
        OR EXISTS (SELECT 1 FROM dataset_source_retention_members WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) AND pin_state<>'PINNED')
        OR NOT EXISTS (SELECT 1 FROM execution_anchor a JOIN tenant_concurrency_queries q ON q.query_id=a.execution_id
            WHERE a.execution_id=NEW.read_id AND a.owner_id=NEW.owner_id AND a.owner_incarnation=NEW.owner_incarnation
                AND a.fencing_token=NEW.owner_fence AND a.expires_at>clock_timestamp()
                AND q.tenant_id=NEW.tenant_id AND q.execution_bound) THEN
        RAISE EXCEPTION 'Qualification read lacks its exact retained candidate and ordinary query owner';
    END IF;
    RETURN NEW;
END $$;
