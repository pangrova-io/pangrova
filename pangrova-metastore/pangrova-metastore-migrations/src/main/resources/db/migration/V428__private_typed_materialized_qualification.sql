-- Preserve the existing logical definition as the private typed candidate owner.
-- No new table, column, public role or public read path.
CREATE OR REPLACE FUNCTION dataset_guard_qualification_read() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE parent training_dataset_lifecycle%ROWTYPE;
    typed_candidate BOOLEAN;
    typed_inventory TEXT;
    typed_schema JSONB;
    member_count BIGINT;
BEGIN
    IF TG_OP='DELETE' THEN
        IF OLD.read_purpose IN ('QUALIFICATION','MATERIALIZED_QUALIFICATION') THEN
            RAISE EXCEPTION 'Qualification read receipt is immutable';
        END IF;
        RETURN OLD;
    END IF;
    IF NEW.read_purpose='PUBLIC' AND EXISTS (SELECT 1 FROM training_dataset_versions v
        WHERE v.definition_json ? 'private_typed_materialized_inventory_sha256' AND
        (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)) THEN
        RAISE EXCEPTION 'Private typed Dataset qualification has no public read lease';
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
        SELECT (v.definition_json ? 'private_typed_materialized_inventory_sha256'),
               v.definition_json->>'private_typed_materialized_inventory_sha256',
               v.definition_json->'schema'
          INTO STRICT typed_candidate,typed_inventory,typed_schema
        FROM training_dataset_versions v WHERE
            (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
        SELECT count(*) INTO member_count FROM dataset_source_retention_members WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
        IF parent.state<>'PUBLISHED' OR parent.pin_state<>'PINNED'
            OR parent.read_strategy<>'MATERIALIZED'
            OR parent.private_singleton_qualification
            OR (typed_candidate AND (NEW.read_purpose<>'MATERIALIZED_QUALIFICATION'
                OR parent.public_source_vector OR member_count<>1
                OR typed_inventory IS NULL OR typed_inventory !~ '^[0-9a-f]{64}$'
                OR parent.source_location NOT LIKE 's3://%'
                OR jsonb_typeof(typed_schema) IS DISTINCT FROM 'object'
                OR NOT EXISTS (SELECT 1 FROM jsonb_each_text(typed_schema) AS declared(name,kind)
                    WHERE kind ~ '^VECTOR\([1-9][0-9]*(,DOUBLE)?\)$')
                OR NOT EXISTS (SELECT 1 FROM artifact_build_dependencies d
                    WHERE (d.tenant_id,d.job_id)=(parent.tenant_id,parent.job_id)
                      AND d.dependency_kind='TABULAR_OUTPUT_LOGICAL_TYPES'
                      AND d.dependency_id='vector-ordinals-v1'
                      AND d.dependency_version ~ '^[0-9a-f]{64}$')))
            OR (NOT typed_candidate AND
                (parent.public_source_vector IS DISTINCT FROM (NEW.read_purpose='PUBLIC') OR member_count<2))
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
