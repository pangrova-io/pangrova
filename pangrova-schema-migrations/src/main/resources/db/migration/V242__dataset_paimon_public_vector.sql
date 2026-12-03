-- A public vector may include a serving versioned-S3 Paimon publication only when
-- every Paimon member matches the original accepted inventory and its own owner.
-- Do not promote historical private qualification or infer a hold from a snapshot number.
CREATE FUNCTION dataset_public_paimon_member_accepted(m dataset_source_retention_members)
RETURNS BOOLEAN LANGUAGE SQL STABLE AS $$
    SELECT EXISTS (
        SELECT 1 FROM paimon_accepted_publication_inventory a
        JOIN paimon_catalog_initial_schemas seed
          ON seed.table_uuid=a.table_uuid AND seed.branch=a.branch
         AND seed.schema_fingerprint=a.schema_fingerprint
        JOIN catalog_descriptor_revisions d
          ON d.name=a.catalog_name AND d.incarnation_id=a.catalog_incarnation AND d.revision=a.catalog_revision
        WHERE (m).source_format='PAIMON' AND a.tenant_id=(m).tenant_id
          AND a.table_uuid::text=(m).source_uuid AND a.selected_snapshot::text=(m).source_snapshot
          AND a.table_root=(m).source_location AND a.table_root LIKE 's3://%'
          AND a.schema_fingerprint=(m).source_schema_fingerprint
          AND a.catalog_name || '.' || a.schema_name || '.' || a.table_name=(m).source_id
          AND 'paimon-publication-v1:' || a.selected_revision::text || ':' || a.fingerprint=(m).source_identity
          AND d.provider='paimon' AND d.state='ACTIVE' AND d.deployment_use='SERVING'
          AND d.properties->>'metastore'='pangrova' AND d.properties->>'warehouse' LIKE 's3://%'
          AND ((m).pin_state<>'PINNED' OR EXISTS (
              SELECT 1 FROM paimon_retained_publication_owners o
              WHERE o.tenant_id=(m).tenant_id AND o.owner_id=(m).pin_owner
                AND o.fingerprint=a.fingerprint AND o.revoked_at IS NULL))
    )
$$;

-- Retain V239's canonical source-vector/retirement invariants, extending only
-- its public format projection with the independently qualified Paimon evidence.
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
