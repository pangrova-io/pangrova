-- An ordered result is owned by a protected generation, never by concatenating its source rows.
-- Existing private snapshot candidates and public read-lease admission are unchanged.
CREATE FUNCTION dataset_has_retained_materialized_export(p training_dataset_lifecycle, sources JSONB, members INTEGER)
RETURNS BOOLEAN LANGUAGE SQL STABLE AS $$
    SELECT EXISTS (
        SELECT 1
        FROM artifact_build_jobs j
        JOIN artifact_build_dispatch_specs s USING (tenant_id,job_id)
        JOIN catalog_export_requests r USING (tenant_id,job_id)
        WHERE j.tenant_id=(p).tenant_id AND j.job_id=(p).job_id
          AND (p).read_strategy='MATERIALIZED' AND NOT (p).public_snapshot_vector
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
        max(ordinal),jsonb_object_agg(source_id,source_snapshot),bool_and(CASE WHEN NOT p.public_snapshot_vector THEN TRUE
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
    IF p.public_snapshot_vector AND (members<2 OR NOT public_formats OR (p.snapshot_member_vector IS NOT NULL AND
            p.snapshot_member_vector IS DISTINCT FROM dataset_snapshot_member_vector(p))) THEN
        RAISE EXCEPTION 'Public Dataset reference differs from its complete enrolled vector';
    END IF;
    IF members>1 AND NOT p.public_snapshot_vector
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
