-- Existing scalar publications and metadata-only candidates keep their original admission and identity.
ALTER TABLE training_dataset_lifecycle
    ADD COLUMN public_snapshot_vector BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN snapshot_member_vector JSONB,
    ADD CONSTRAINT dataset_public_vector_shape CHECK (
        (NOT public_snapshot_vector AND snapshot_member_vector IS NULL)
        OR (public_snapshot_vector AND read_strategy='SNAPSHOT' AND NOT private_singleton_qualification
            AND job_id IS NULL AND ((snapshot_manifest_sha256 IS NULL AND snapshot_member_vector IS NULL)
                OR (snapshot_manifest_sha256 IS NOT NULL AND snapshot_member_vector IS NOT NULL
                    AND jsonb_typeof(snapshot_member_vector)='array'
                    AND jsonb_array_length(snapshot_member_vector) BETWEEN 2 AND 16))));

-- Retain the original physical proof separately from the mutable acquisition/release states.
CREATE FUNCTION dataset_snapshot_member_vector(p training_dataset_lifecycle) RETURNS JSONB LANGUAGE sql STABLE AS $$
    SELECT jsonb_agg(jsonb_build_array(m.source_id,m.source_snapshot,m.source_format,m.source_uuid,
        m.source_location,m.source_schema_fingerprint,m.source_catalog_sha256,m.source_identity,m.pin_owner)
        ORDER BY m.ordinal)
    FROM dataset_source_retention_members m WHERE
        (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)=
        (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
$$;

CREATE FUNCTION dataset_guard_public_vector_identity() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.public_snapshot_vector<>OLD.public_snapshot_vector OR
        (OLD.snapshot_member_vector IS NOT NULL AND
            ROW(NEW.snapshot_member_vector,NEW.snapshot_manifest_sha256,NEW.snapshot_source_identity,NEW.snapshot_published_at)
            IS DISTINCT FROM
            ROW(OLD.snapshot_member_vector,OLD.snapshot_manifest_sha256,OLD.snapshot_source_identity,OLD.snapshot_published_at))
        OR (OLD.snapshot_member_vector IS NULL AND NEW.snapshot_member_vector IS NOT NULL AND
            (OLD.state<>'PUBLISHING' OR NEW.state<>'PUBLISHED' OR NEW.pin_state<>'PINNED'
                OR NEW.snapshot_member_vector IS DISTINCT FROM dataset_snapshot_member_vector(NEW))) THEN
        RAISE EXCEPTION 'Dataset public snapshot vector differs from its original enrolled publication';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER dataset_public_vector_identity BEFORE UPDATE OF public_snapshot_vector,snapshot_member_vector,
    snapshot_manifest_sha256,snapshot_source_identity,snapshot_published_at
    ON training_dataset_lifecycle FOR EACH ROW EXECUTE FUNCTION dataset_guard_public_vector_identity();

CREATE OR REPLACE FUNCTION dataset_require_member_projection(p training_dataset_lifecycle)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE members INTEGER; absent_count INTEGER; intended_count INTEGER; pinned_count INTEGER;
        releasing_count INTEGER; released_count INTEGER; highest_ordinal INTEGER; observed JSONB; expected JSONB; public_formats BOOLEAN;
BEGIN
    SELECT count(*),count(*) FILTER (WHERE pin_state='ABSENT'),
        count(*) FILTER (WHERE pin_state='INTENDED'),count(*) FILTER (WHERE pin_state='PINNED'),
        count(*) FILTER (WHERE pin_state='RELEASING' AND release_claim_id IS NOT NULL),
        count(*) FILTER (WHERE pin_state='RELEASED' AND release_ack_at IS NOT NULL),
        max(ordinal),jsonb_object_agg(source_id,source_snapshot),bool_and(source_format IN ('ICEBERG','LANCE'))
        INTO members,absent_count,intended_count,pinned_count,releasing_count,released_count,highest_ordinal,observed,public_formats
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
    IF p.public_snapshot_vector AND (members<2 OR NOT public_formats OR (p.snapshot_member_vector IS NOT NULL AND
            p.snapshot_member_vector IS DISTINCT FROM dataset_snapshot_member_vector(p))) THEN
        RAISE EXCEPTION 'Public Dataset reference differs from its complete enrolled vector';
    END IF;
    IF members>1 AND NOT p.public_snapshot_vector
        AND (p.state='PUBLISHED' OR p.job_id IS NOT NULL OR p.snapshot_source_identity IS NOT NULL) THEN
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
    IF parent.public_snapshot_vector OR parent.state IS DISTINCT FROM 'PUBLISHING' OR parent.pin_state IS DISTINCT FROM 'PINNED'
        OR parent.read_strategy IS DISTINCT FROM 'SNAPSHOT' OR parent.snapshot_manifest_sha256 IS NOT NULL
        OR parent.retention_until<=NEW.planned_at OR member_count<>NEW.member_count OR pinned_count<>member_count
        OR parent.private_singleton_qualification IS DISTINCT FROM (NEW.member_count=1)
        OR (parent.private_singleton_qualification AND NOT dataset_private_singleton_accepted(parent,TRUE)) THEN
        RAISE EXCEPTION 'Dataset qualification requires a live complete retained candidate';
    END IF;
    RETURN NEW;
END $$;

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
        IF OLD.read_purpose='PUBLIC' AND NEW.read_purpose='PUBLIC' THEN
            IF (to_jsonb(OLD)-ARRAY['state','updated_at','drained_at'])
                    IS DISTINCT FROM (to_jsonb(NEW)-ARRAY['state','updated_at','drained_at'])
                AND EXISTS (SELECT 1 FROM training_dataset_lifecycle p WHERE p.public_snapshot_vector AND
                    (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version) IN
                    ((OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version),
                     (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version))) THEN
                RAISE EXCEPTION 'Published Dataset vector read identity is immutable';
            END IF;
            RETURN NEW;
        END IF;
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
        SELECT * INTO STRICT parent FROM training_dataset_lifecycle WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) FOR UPDATE;
        IF parent.public_snapshot_vector THEN
            IF parent.state<>'PUBLISHED' OR parent.pin_state<>'PINNED'
                OR NEW.read_strategy<>'SNAPSHOT' OR NEW.manifest_sha256 IS DISTINCT FROM parent.snapshot_manifest_sha256
                OR NEW.state<>'PREPARING' OR NEW.expires_at>parent.retention_until
                OR NEW.principal IS DISTINCT FROM parent.publication_principal
                OR NEW.projection_json IS DISTINCT FROM parent.columns_json
                OR NOT EXISTS (SELECT 1 FROM execution_anchor a JOIN tenant_concurrency_queries q ON q.query_id=a.execution_id
                    WHERE a.execution_id=NEW.read_id AND a.owner_id=NEW.owner_id AND a.owner_incarnation=NEW.owner_incarnation
                        AND a.fencing_token=NEW.owner_fence AND a.expires_at>clock_timestamp()
                        AND q.tenant_id=NEW.tenant_id AND q.execution_bound)
                OR parent.snapshot_member_vector IS NULL
                OR parent.snapshot_member_vector IS DISTINCT FROM dataset_snapshot_member_vector(parent) THEN
                RAISE EXCEPTION 'Dataset public read lacks its published source vector';
            END IF;
        ELSIF (SELECT count(*) FROM dataset_source_retention_members WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version))>1 THEN
            RAISE EXCEPTION 'Dataset multi-source public reads not qualified';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO parent FROM training_dataset_lifecycle WHERE
        (tenant_id,catalog_name,schema_name,dataset_name,version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) FOR UPDATE;
    IF parent.public_snapshot_vector OR parent.state IS DISTINCT FROM 'PUBLISHING' OR parent.pin_state IS DISTINCT FROM 'PINNED'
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
