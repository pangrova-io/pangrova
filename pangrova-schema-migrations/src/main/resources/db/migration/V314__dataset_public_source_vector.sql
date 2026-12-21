-- Reuse the one immutable source-vector admission marker across both read strategies.
-- Every existing true value was SNAPSHOT; all existing private candidates remain false.
ALTER TABLE training_dataset_lifecycle RENAME COLUMN public_snapshot_vector TO public_source_vector;
ALTER TABLE training_dataset_lifecycle DROP CONSTRAINT dataset_public_vector_shape,
    ADD CONSTRAINT dataset_public_vector_shape CHECK (
        (NOT public_source_vector AND snapshot_member_vector IS NULL)
        OR (public_source_vector AND NOT private_singleton_qualification AND (
            (read_strategy='SNAPSHOT' AND job_id IS NULL AND (
                (snapshot_manifest_sha256 IS NULL AND snapshot_member_vector IS NULL)
                OR (snapshot_manifest_sha256 IS NOT NULL AND snapshot_member_vector IS NOT NULL
                    AND jsonb_typeof(snapshot_member_vector)='array'
                    AND jsonb_array_length(snapshot_member_vector) BETWEEN 2 AND 16)))
            OR (read_strategy='MATERIALIZED' AND snapshot_member_vector IS NULL
                AND snapshot_manifest_sha256 IS NULL AND snapshot_source_identity IS NULL))));


CREATE OR REPLACE FUNCTION dataset_guard_public_vector_identity() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.public_source_vector<>OLD.public_source_vector OR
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

CREATE OR REPLACE FUNCTION dataset_has_retained_materialized_export(p training_dataset_lifecycle, sources JSONB, members INTEGER)
RETURNS BOOLEAN LANGUAGE SQL STABLE AS $$
    SELECT EXISTS (
        SELECT 1
        FROM artifact_build_jobs j
        JOIN artifact_build_dispatch_specs s USING (tenant_id,job_id)
        JOIN catalog_export_requests r USING (tenant_id,job_id)
        WHERE j.tenant_id=(p).tenant_id AND j.job_id=(p).job_id
          AND (p).read_strategy='MATERIALIZED'
          AND NOT (p).private_singleton_qualification AND (p).snapshot_source_identity IS NULL
          AND j.artifact_type='TABULAR_EXPORT' AND j.execution_kind='EXPORT'
          AND (j.artifact_id,j.staging_generation,j.source_id,j.source_snapshot)=
              ((p).artifact_id,(p).generation,(p).source_id,(p).source_snapshot)
          AND s.principal=(p).publication_principal AND s.authorization_scope_bytes=(p).authorization_scope_bytes
          AND r.requested_by=s.principal AND r.object_kind='TRAINING_DATASET'
          AND (r.catalog_name,r.schema_name,r.object_name,r.object_version,r.generation,r.artifact_id)=
              ((p).catalog_name,(p).schema_name,(p).dataset_name,(p).version,(p).generation,(p).artifact_id)
          AND r.dependency_sha256=j.dependency_set_sha256
          AND (SELECT count(*)=members+1
                      AND jsonb_object_agg(d.dependency_id,d.dependency_version)
                          FILTER (WHERE d.dependency_kind='SOURCE_SNAPSHOT')=sources
                      AND count(*) FILTER (WHERE d.dependency_kind='TABULAR_OUTPUT_SCHEMA'
                          AND d.dependency_id='named-struct-v1' AND d.dependency_version=(p).output_schema_sha256)=1
               FROM artifact_build_dependencies d WHERE (d.tenant_id,d.job_id)=(j.tenant_id,j.job_id))
          AND ((p).state<>'PUBLISHED' OR (j.state='PUBLISHED' AND EXISTS (
              SELECT 1 FROM tabular_export_generations g
              WHERE (g.tenant_id,g.job_id,g.artifact_id,g.generation)=(j.tenant_id,j.job_id,j.artifact_id,j.staging_generation)
                AND g.state='ACTIVE' AND (p).manifest_sha256=g.manifest_sha256 AND j.manifest_sha256=g.manifest_sha256
                AND (p).manifest_schema_sha256=(p).output_schema_sha256
                AND ((p).manifest_row_count,(p).manifest_object_count,(p).manifest_total_bytes)=
                    (g.row_count,g.object_count,g.total_bytes))))
    )
$$;

CREATE OR REPLACE FUNCTION dataset_require_member_projection(p training_dataset_lifecycle)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE members INTEGER; absent_count INTEGER; intended_count INTEGER; pinned_count INTEGER;
        releasing_count INTEGER; released_count INTEGER; highest_ordinal INTEGER; observed JSONB; expected JSONB; public_formats BOOLEAN;
BEGIN
    SELECT count(*),count(*) FILTER (WHERE pin_state='ABSENT'),
        count(*) FILTER (WHERE pin_state='INTENDED'),count(*) FILTER (WHERE pin_state='PINNED'),
        count(*) FILTER (WHERE pin_state='RELEASING' AND release_claim_id IS NOT NULL),
        count(*) FILTER (WHERE pin_state='RELEASED' AND release_ack_at IS NOT NULL),
        max(ordinal),jsonb_object_agg(source_id,source_snapshot),bool_and(CASE WHEN NOT p.public_source_vector THEN TRUE
            WHEN m.source_format='PAIMON'
            THEN dataset_public_paimon_member_accepted(m)
            ELSE m.source_format IN ('ICEBERG','LANCE') END)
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
    IF p.public_source_vector AND (members<2 OR NOT public_formats OR (p.snapshot_member_vector IS NOT NULL AND
            p.snapshot_member_vector IS DISTINCT FROM dataset_snapshot_member_vector(p))) THEN
        RAISE EXCEPTION 'Public Dataset reference differs from its complete enrolled vector';
    END IF;
    IF members>1 AND (p.read_strategy='MATERIALIZED' OR NOT p.public_source_vector)
        AND (p.state='PUBLISHED' OR p.job_id IS NOT NULL OR p.snapshot_source_identity IS NOT NULL)
        AND NOT dataset_has_retained_materialized_export(p,observed,members) THEN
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
    IF parent.public_source_vector OR parent.state IS DISTINCT FROM 'PUBLISHING' OR parent.pin_state IS DISTINCT FROM 'PINNED'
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
        IF OLD.read_purpose IN ('QUALIFICATION','MATERIALIZED_QUALIFICATION') THEN
            RAISE EXCEPTION 'Qualification read receipt is immutable';
        END IF;
        RETURN OLD;
    END IF;
    -- The private materialized data reader is intentionally separate from the
    -- metadata-only qualification and from all public read admissions.
    IF TG_OP='UPDATE' THEN
        IF OLD.read_purpose='MATERIALIZED_QUALIFICATION' OR NEW.read_purpose='MATERIALIZED_QUALIFICATION' THEN
            IF (to_jsonb(OLD)-ARRAY['state','updated_at','drained_at'])
                    IS DISTINCT FROM (to_jsonb(NEW)-ARRAY['state','updated_at','drained_at']) THEN
                RAISE EXCEPTION 'Materialized qualification read identity is immutable';
            END IF;
            IF (OLD.state='DRAINED' AND NEW IS DISTINCT FROM OLD)
                OR (OLD.state='CLOSING' AND NEW.state NOT IN ('CLOSING','DRAINED'))
                OR (OLD.state='ACTIVE' AND NEW.state='PREPARING') THEN
                RAISE EXCEPTION 'Materialized qualification read has no terminal reversal';
            END IF;
            RETURN NEW;
        END IF;
    ELSIF NEW.read_purpose='MATERIALIZED_QUALIFICATION' OR
        (NEW.read_purpose='PUBLIC' AND NEW.read_strategy='MATERIALIZED' AND EXISTS (
            SELECT 1 FROM training_dataset_lifecycle p WHERE p.public_source_vector
                AND p.read_strategy='MATERIALIZED' AND
                (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)=
                (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version))) THEN
        SELECT * INTO STRICT parent FROM training_dataset_lifecycle WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) FOR UPDATE;
        -- Reuse the frozen vector and generation proof, including the complete
        -- pinned input set, ordered manifest and live published generation.
        PERFORM dataset_require_member_projection(parent);
        IF parent.state<>'PUBLISHED' OR parent.pin_state<>'PINNED'
            OR parent.read_strategy<>'MATERIALIZED'
            OR parent.public_source_vector IS DISTINCT FROM (NEW.read_purpose='PUBLIC')
            OR parent.private_singleton_qualification
            OR (SELECT count(*) FROM dataset_source_retention_members WHERE
                (tenant_id,catalog_name,schema_name,dataset_name,version)=
                (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version))<2
            OR NEW.generation IS DISTINCT FROM parent.generation
            OR NEW.manifest_sha256 IS DISTINCT FROM parent.manifest_sha256
            OR NEW.principal IS DISTINCT FROM parent.publication_principal
            OR NOT (parent.columns_json @> NEW.projection_json)
            OR NEW.range_stop>parent.manifest_row_count OR NEW.range_start>=NEW.range_stop
            OR NEW.state<>'PREPARING' OR NEW.expires_at>parent.retention_until
            OR NEW.expires_at<=clock_timestamp()
            OR NOT EXISTS (SELECT 1 FROM execution_anchor a
                JOIN tenant_concurrency_queries q ON q.query_id=a.execution_id
                WHERE a.execution_id=NEW.read_id AND a.owner_id=NEW.owner_id
                    AND a.owner_incarnation=NEW.owner_incarnation AND a.fencing_token=NEW.owner_fence
                    AND a.expires_at>clock_timestamp() AND q.tenant_id=NEW.tenant_id AND q.execution_bound) THEN
            RAISE EXCEPTION 'Materialized qualification read lacks its exact published output and ordinary query owner';
        END IF;
        RETURN NEW;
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
                AND EXISTS (SELECT 1 FROM training_dataset_lifecycle p WHERE p.public_source_vector AND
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
        IF parent.public_source_vector THEN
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
    IF parent.public_source_vector OR parent.state IS DISTINCT FROM 'PUBLISHING' OR parent.pin_state IS DISTINCT FROM 'PINNED'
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

CREATE OR REPLACE FUNCTION dataset_guard_physical_manifest() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE parent training_dataset_lifecycle%ROWTYPE;
DECLARE intake dataset_physical_manifest_intakes%ROWTYPE;
BEGIN
    IF TG_OP='UPDATE' THEN
        IF TG_TABLE_NAME<>'dataset_physical_split_manifests' THEN
            RAISE EXCEPTION 'Physical Dataset manifest receipts are immutable';
        END IF;
        IF (OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,
                OLD.plan_sha256,OLD.logical_manifest_sha256,OLD.storage_scope_sha256,OLD.member_count)
                IS DISTINCT FROM
               (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,
                NEW.plan_sha256,NEW.logical_manifest_sha256,NEW.storage_scope_sha256,NEW.member_count) THEN
            RAISE EXCEPTION 'Physical Dataset manifest receipts are immutable';
        END IF;
        IF (OLD.publication_state='SEALED' AND NEW.publication_state='RECLAIMING' AND NEW.reclaim_steps=0)
            OR (OLD.publication_state='RECLAIMING' AND NEW.publication_state='RECLAIMING'
                AND NEW.reclaim_steps=OLD.reclaim_steps+1) THEN
            IF NEW.sealed_at IS DISTINCT FROM OLD.sealed_at OR NEW.page_count<>OLD.page_count THEN
                RAISE EXCEPTION 'Physical Dataset retired manifest receipts are immutable';
            END IF;
            PERFORM dataset_require_physical_retired_owner(OLD.tenant_id,OLD.catalog_name,
                OLD.schema_name,OLD.dataset_name,OLD.version);
            RETURN NEW;
        END IF;
        IF OLD.publication_state<>'PREPARING' OR NEW.publication_state<>'SEALED' THEN
            RAISE EXCEPTION 'Physical Dataset manifest receipts are immutable';
        END IF;
        SELECT * INTO intake FROM dataset_physical_manifest_intakes
            WHERE build_id=OLD.intake_build_id FOR UPDATE;
        IF NOT FOUND OR intake.reclaiming OR NOT intake.frozen OR intake.member_count<>NEW.member_count
            OR intake.prepared_member_count<>NEW.member_count
            OR intake.prepared_page_count<>NEW.page_count
            OR NEW.sealed_at>=intake.lease_until THEN
            RAISE EXCEPTION 'Physical Dataset prepared manifest is incomplete';
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN
        -- An inactive intake is marked reclaiming by its exact owner or reaper.
        -- Its unpublished page/header inventory is not protected by a reader lease.
        IF EXISTS (
            SELECT 1 FROM dataset_physical_split_manifests m
            WHERE (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version,m.plan_sha256)=
                (OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,OLD.plan_sha256)
            AND m.publication_state='PREPARING' AND NOT EXISTS (
                SELECT 1 FROM dataset_physical_manifest_intakes i
                WHERE i.build_id=m.intake_build_id AND NOT i.reclaiming)
        ) THEN
            RETURN OLD;
        END IF;
        PERFORM dataset_require_physical_retired_owner(OLD.tenant_id,OLD.catalog_name,
            OLD.schema_name,OLD.dataset_name,OLD.version);
        IF NOT EXISTS (
            SELECT 1 FROM dataset_physical_split_manifests m WHERE
                (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version,m.plan_sha256)=
                (OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,OLD.plan_sha256)
                AND m.publication_state='RECLAIMING'
        ) THEN
            RAISE EXCEPTION 'Physical Dataset retired root has not entered reclamation';
        END IF;
        IF TG_TABLE_NAME='dataset_physical_split_manifests' AND EXISTS (
            SELECT 1 FROM dataset_physical_split_pages p WHERE
                (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.plan_sha256)=
                (OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,OLD.plan_sha256)
        ) THEN
            RAISE EXCEPTION 'Physical Dataset retired root has not drained its pages';
        END IF;
        RETURN OLD;
    END IF;
    SELECT * INTO parent FROM training_dataset_lifecycle WHERE
        (tenant_id,catalog_name,schema_name,dataset_name,version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) FOR UPDATE;
    IF parent.state IS DISTINCT FROM 'PUBLISHED' OR parent.pin_state IS DISTINCT FROM 'PINNED'
        OR parent.read_strategy IS DISTINCT FROM 'SNAPSHOT' THEN
        RAISE EXCEPTION 'Physical manifest requires the live published Dataset owner';
    END IF;
    IF parent.public_source_vector THEN
        -- Reuse every established source/pin/accepted-Paimon and logical vector invariant.
        PERFORM dataset_require_member_projection(parent);
        IF parent.snapshot_member_vector IS NULL
            OR parent.snapshot_member_vector IS DISTINCT FROM dataset_snapshot_member_vector(parent) THEN
            RAISE EXCEPTION 'Physical manifest requires the complete live published source vector';
        END IF;
        IF TG_OP='INSERT' THEN
            IF TG_TABLE_NAME='dataset_physical_split_manifests' THEN
                IF NEW.publication_state<>'PREPARING' THEN
                    RAISE EXCEPTION 'Physical vector requires its original frozen intake';
                END IF;
            ELSIF NOT EXISTS (
                SELECT 1 FROM dataset_physical_split_manifests m WHERE
                    (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version,m.plan_sha256)=
                    (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,NEW.plan_sha256)
                    AND m.publication_state='PREPARING') THEN
                RAISE EXCEPTION 'Physical vector page requires its original prepared root';
            END IF;
        END IF;
    ELSE
        IF (SELECT count(*) FROM dataset_source_retention_members WHERE
                (tenant_id,catalog_name,schema_name,dataset_name,version)=
                (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version))<>1
            OR NOT EXISTS (SELECT 1 FROM dataset_source_retention_members m WHERE
                (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)=
                (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
                AND m.ordinal=0 AND m.pin_state='PINNED' AND m.pin_owner=parent.pin_owner
                AND m.source_identity=parent.snapshot_source_identity AND m.source_id=parent.source_id
                AND m.source_snapshot=parent.source_snapshot AND m.source_location=parent.source_location
                AND m.source_catalog_sha256=parent.source_catalog_sha256) THEN
            RAISE EXCEPTION 'Physical manifest requires the live published scalar Dataset owner';
        END IF;
    END IF;
    IF TG_TABLE_NAME='dataset_physical_split_manifests' THEN
        IF NEW.logical_manifest_sha256 IS DISTINCT FROM parent.snapshot_manifest_sha256
            OR NEW.sealed_at>=parent.retention_until THEN
            RAISE EXCEPTION 'Physical manifest differs from the immutable logical publication';
        END IF;
        IF TG_OP='INSERT' AND NEW.publication_state='RECLAIMING' THEN
            RAISE EXCEPTION 'Physical Dataset retired metadata must originate from a published seal';
        END IF;
        IF TG_OP='INSERT' AND NEW.publication_state='PREPARING' THEN
            SELECT * INTO intake FROM dataset_physical_manifest_intakes
                WHERE build_id=NEW.intake_build_id FOR UPDATE;
            IF NOT FOUND OR intake.reclaiming OR NOT intake.frozen OR intake.prepared_member_count<>0
                OR (intake.tenant_id,intake.catalog_name,intake.schema_name,intake.dataset_name,intake.version,
                    intake.logical_manifest_sha256,intake.storage_scope_sha256,intake.member_count)
                    IS DISTINCT FROM
                   (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,
                    NEW.logical_manifest_sha256,NEW.storage_scope_sha256,NEW.member_count) THEN
                RAISE EXCEPTION 'Physical Dataset preparation differs from the frozen intake';
            END IF;
        END IF;
    END IF;
    RETURN NEW;
END $$;
