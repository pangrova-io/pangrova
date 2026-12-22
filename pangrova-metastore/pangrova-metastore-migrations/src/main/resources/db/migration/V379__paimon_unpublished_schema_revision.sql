-- Immutable second declaration, only before the first data publication.
-- The original seed and all publication/receipt constraints remain in force.
CREATE TABLE paimon_unpublished_schema_additions (
    table_uuid UUID NOT NULL,
    branch TEXT NOT NULL CHECK (branch='main'),
    parent_revision UUID NOT NULL,
    reference_revision UUID NOT NULL UNIQUE CHECK (reference_revision<>parent_revision),
    parent_fingerprint TEXT NOT NULL CHECK (parent_fingerprint ~ '^[0-9a-f]{64}$'),
    schema_id BIGINT NOT NULL CHECK (schema_id=1),
    schema_fingerprint TEXT NOT NULL CHECK (schema_fingerprint ~ '^[0-9a-f]{64}$'
        AND schema_fingerprint<>parent_fingerprint),
    schema_uri TEXT NOT NULL CHECK (octet_length(schema_uri) BETWEEN 1 AND 8192),
    schema_wire BYTEA NOT NULL CHECK (octet_length(schema_wire) BETWEEN 1 AND 4194304),
    schema_sha256 BYTEA NOT NULL CHECK (octet_length(schema_sha256)=32 AND schema_sha256=sha256(schema_wire)),
    execution_id TEXT NOT NULL UNIQUE CHECK (octet_length(execution_id) BETWEEN 1 AND 255),
    principal TEXT NOT NULL CHECK (octet_length(principal) BETWEEN 1 AND 1024),
    PRIMARY KEY (table_uuid,branch),
    FOREIGN KEY (table_uuid,branch) REFERENCES paimon_catalog_initial_schemas(table_uuid,branch)
);
CREATE TRIGGER paimon_unpublished_schema_immutable BEFORE UPDATE OR DELETE ON paimon_unpublished_schema_additions
    FOR EACH ROW EXECUTE FUNCTION reject_paimon_catalog_evidence_mutation();

-- Select only an exact matched schema. A missing successor cannot expose schema zero at an evolved head.
CREATE VIEW paimon_authoritative_schema_heads AS
SELECT h.table_uuid,h.branch,h.schema_id,h.schema_fingerprint,s.schema_uri,s.schema_wire,s.schema_sha256
FROM paimon_catalog_heads h JOIN paimon_catalog_initial_schemas s
    USING(table_uuid,branch,schema_id,schema_fingerprint)
UNION ALL
SELECT h.table_uuid,h.branch,h.schema_id,h.schema_fingerprint,s.schema_uri,s.schema_wire,s.schema_sha256
FROM paimon_catalog_heads h JOIN paimon_unpublished_schema_additions s
    USING(table_uuid,branch,schema_id,schema_fingerprint);

CREATE OR REPLACE FUNCTION guard_paimon_catalog_head_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND OLD.schema_id=0 AND NEW.schema_id=1 THEN
        IF OLD.snapshot_id<>0 OR NEW.snapshot_id<>0 OR OLD.accepted_revision IS NOT NULL
           OR NEW.accepted_revision IS NOT NULL OR OLD.table_root NOT LIKE 's3://%'
           OR ROW(NEW.table_uuid,NEW.branch,NEW.catalog_name,NEW.catalog_incarnation,NEW.catalog_revision,
                  NEW.tenant_id,NEW.schema_name,NEW.table_name,NEW.storage_namespace,NEW.table_root)
              IS DISTINCT FROM
              ROW(OLD.table_uuid,OLD.branch,OLD.catalog_name,OLD.catalog_incarnation,OLD.catalog_revision,
                  OLD.tenant_id,OLD.schema_name,OLD.table_name,OLD.storage_namespace,OLD.table_root)
           OR NOT EXISTS (
               SELECT 1 FROM paimon_unpublished_schema_additions s
               JOIN paimon_catalog_initial_schemas i USING(table_uuid,branch)
               WHERE s.table_uuid=OLD.table_uuid AND s.branch=OLD.branch
                 AND i.schema_fingerprint=OLD.schema_fingerprint AND s.parent_fingerprint=i.schema_fingerprint
                 AND s.parent_revision=OLD.reference_revision AND s.reference_revision=NEW.reference_revision
                 AND s.schema_fingerprint=NEW.schema_fingerprint
                 AND s.schema_uri=OLD.table_root || '/schema/schema-1'
           ) OR EXISTS (
               SELECT 1 FROM paimon_catalog_preparations p WHERE p.table_uuid=OLD.table_uuid AND p.branch=OLD.branch
           ) OR EXISTS (
               SELECT 1 FROM write_commit_receipts w WHERE w.tenant_id=OLD.tenant_id AND w.catalog_name=OLD.catalog_name
                 AND w.table_name=OLD.schema_name || '.' || OLD.table_name AND w.state='PENDING'
           ) THEN RAISE EXCEPTION 'Paimon schema addition requires its exact idle unpublished root'; END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Catalog root ownership cannot be released without a retirement protocol'; END IF;
    IF ROW(NEW.table_uuid,NEW.branch,NEW.catalog_name,NEW.catalog_incarnation,NEW.catalog_revision,NEW.tenant_id,
           NEW.schema_name,NEW.table_name,NEW.storage_namespace,NEW.table_root,NEW.schema_id,NEW.schema_fingerprint)
       IS DISTINCT FROM
       ROW(OLD.table_uuid,OLD.branch,OLD.catalog_name,OLD.catalog_incarnation,OLD.catalog_revision,OLD.tenant_id,
           OLD.schema_name,OLD.table_name,OLD.storage_namespace,OLD.table_root,OLD.schema_id,OLD.schema_fingerprint)
       OR NEW.snapshot_id<>OLD.snapshot_id+1 OR NEW.reference_revision=OLD.reference_revision
       OR NEW.accepted_revision IS DISTINCT FROM NEW.reference_revision OR NOT EXISTS (
          SELECT 1 FROM paimon_catalog_publications WHERE table_uuid=OLD.table_uuid AND branch=OLD.branch
            AND parent_revision=OLD.reference_revision AND parent_snapshot=OLD.snapshot_id
            AND reference_revision=NEW.reference_revision AND snapshot_id=NEW.snapshot_id
       ) THEN RAISE EXCEPTION 'Paimon catalog head requires its exact accepted successor'; END IF;
    RETURN NEW;
END;
$$;

-- Inserting the authorized SDK result and advancing its exact head are indivisible.
CREATE FUNCTION advance_paimon_unpublished_schema() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE paimon_catalog_heads SET reference_revision=NEW.reference_revision,
        schema_id=NEW.schema_id,schema_fingerprint=NEW.schema_fingerprint
    WHERE table_uuid=NEW.table_uuid AND branch=NEW.branch AND reference_revision=NEW.parent_revision
        AND schema_id=0 AND schema_fingerprint=NEW.parent_fingerprint AND snapshot_id=0;
    IF NOT FOUND THEN RAISE EXCEPTION 'Paimon schema parent is no longer current'; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER paimon_advance_unpublished_schema AFTER INSERT ON paimon_unpublished_schema_additions
    FOR EACH ROW EXECUTE FUNCTION advance_paimon_unpublished_schema();

-- Public vectors keep the original V242 owner and deployment fences. Require the admitted schema bytes.
CREATE OR REPLACE FUNCTION dataset_public_paimon_member_accepted(m dataset_source_retention_members)
RETURNS BOOLEAN LANGUAGE SQL STABLE AS $$
    SELECT EXISTS (
        SELECT 1 FROM paimon_accepted_publication_inventory a
        JOIN paimon_authoritative_schema_heads seed
          ON seed.table_uuid=a.table_uuid AND seed.branch=a.branch
         AND seed.schema_id=a.schema_id AND seed.schema_fingerprint=a.schema_fingerprint
        JOIN paimon_catalog_members schema_member ON schema_member.fingerprint=a.fingerprint
         AND schema_member.uri=seed.schema_uri AND schema_member.sha256=seed.schema_sha256
         AND schema_member.bytes=octet_length(seed.schema_wire)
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
