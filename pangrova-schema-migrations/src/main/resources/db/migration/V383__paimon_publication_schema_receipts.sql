-- The accepted SDK schema belongs to a publication. Advancing the table pointer must not
-- reinterpret an earlier append, compaction, public dataset member or retained reader.
CREATE TABLE paimon_publication_schemas (
    fingerprint VARCHAR(64) PRIMARY KEY REFERENCES paimon_catalog_publications(fingerprint),
    schema_id BIGINT NOT NULL CHECK (schema_id>=0),
    schema_fingerprint TEXT NOT NULL CHECK (octet_length(schema_fingerprint) BETWEEN 1 AND 8192),
    schema_member_ordinal BIGINT,
    FOREIGN KEY (fingerprint,schema_member_ordinal) REFERENCES paimon_catalog_members(fingerprint,ordinal)
);
CREATE TRIGGER paimon_publication_schema_immutable BEFORE UPDATE OR DELETE ON paimon_publication_schemas
    FOR EACH ROW EXECUTE FUNCTION reject_paimon_catalog_evidence_mutation();

-- Capture under the publication transaction's original head lock. Roots without an enrolled
-- SDK declaration have no receipt and cannot participate in managed read or dataset admission.
CREATE FUNCTION capture_paimon_publication_schema() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    parent paimon_catalog_heads%ROWTYPE;
    member_ordinal BIGINT;
BEGIN
    SELECT * INTO STRICT parent FROM paimon_catalog_heads h
     WHERE h.table_uuid=NEW.table_uuid AND h.branch=NEW.branch
       AND h.reference_revision=NEW.parent_revision AND h.snapshot_id=NEW.parent_snapshot FOR UPDATE;
    IF EXISTS (SELECT 1 FROM paimon_catalog_initial_schemas i
                WHERE i.table_uuid=NEW.table_uuid AND i.branch=NEW.branch) THEN
        SELECT CASE WHEN m.bytes=octet_length(s.schema_wire) AND m.sha256=s.schema_sha256 THEN m.ordinal END
          INTO STRICT member_ordinal
          FROM paimon_authoritative_schema_heads s
          JOIN paimon_catalog_members m ON m.fingerprint=NEW.fingerprint
           AND md5(m.uri)=md5(s.schema_uri) AND m.uri=s.schema_uri
         WHERE s.table_uuid=NEW.table_uuid AND s.branch=NEW.branch
           AND s.schema_id=parent.schema_id AND s.schema_fingerprint=parent.schema_fingerprint;
        IF member_ordinal IS NULL THEN RAISE EXCEPTION 'Paimon publication schema member differs from SDK declaration';
        END IF;
    END IF;
    INSERT INTO paimon_publication_schemas(fingerprint,schema_id,schema_fingerprint,schema_member_ordinal)
    VALUES (NEW.fingerprint,parent.schema_id,parent.schema_fingerprint,member_ordinal);
    RETURN NEW;
END;
$$;
CREATE TRIGGER paimon_capture_publication_schema AFTER INSERT ON paimon_catalog_publications
    FOR EACH ROW EXECUTE FUNCTION capture_paimon_publication_schema();

-- Preserve both original owner gates. Only the schema columns come from the sealed publication.
CREATE OR REPLACE VIEW paimon_accepted_publication_inventory AS
SELECT h.table_uuid,h.branch,h.catalog_name,h.catalog_incarnation,h.catalog_revision,h.tenant_id,
       h.schema_name,h.table_name,h.storage_namespace,h.table_root,k.schema_id,k.schema_fingerprint,
       h.reference_revision,h.snapshot_id,h.accepted_revision,
       p.reference_revision AS selected_revision,p.snapshot_id AS selected_snapshot,p.fingerprint,
       a.request_digest,a.membership_digest,s.member_count
FROM paimon_catalog_publications p
JOIN paimon_publication_schemas k ON k.fingerprint=p.fingerprint
JOIN paimon_catalog_heads h ON h.table_uuid=p.table_uuid AND h.branch=p.branch
JOIN paimon_catalog_preparations a ON a.fingerprint=p.fingerprint
JOIN paimon_catalog_membership_seals s ON s.fingerprint=p.fingerprint
JOIN paimon_catalog_owners o ON o.fingerprint=p.fingerprint AND o.write_fingerprint=p.fingerprint
JOIN write_commit_receipts w ON w.commit_fingerprint=o.write_fingerprint
WHERE w.state='COMMITTED' AND w.published_version=p.snapshot_id AND w.manifest_sha256=a.request_digest
  AND w.tenant_id=h.tenant_id AND w.catalog_name=h.catalog_name
  AND w.table_name=h.schema_name || '.' || h.table_name
  AND w.base_snapshot_id=CASE WHEN p.parent_snapshot=0 THEN -1 ELSE p.parent_snapshot END
  AND h.snapshot_id>=p.snapshot_id
UNION ALL
SELECT h.table_uuid,h.branch,h.catalog_name,h.catalog_incarnation,h.catalog_revision,h.tenant_id,
       h.schema_name,h.table_name,h.storage_namespace,h.table_root,k.schema_id,k.schema_fingerprint,
       h.reference_revision,h.snapshot_id,h.accepted_revision,
       p.reference_revision AS selected_revision,p.snapshot_id AS selected_snapshot,p.fingerprint,
       a.request_digest,a.membership_digest,s.member_count
FROM paimon_catalog_publications p
JOIN paimon_publication_schemas k ON k.fingerprint=p.fingerprint
JOIN paimon_catalog_heads h ON h.table_uuid=p.table_uuid AND h.branch=p.branch
JOIN paimon_catalog_preparations a ON a.fingerprint=p.fingerprint
JOIN paimon_catalog_membership_seals s ON s.fingerprint=p.fingerprint
JOIN paimon_catalog_owners o ON o.fingerprint=p.fingerprint AND o.compaction_fingerprint=p.fingerprint
JOIN paimon_compaction_admissions compact ON compact.fingerprint=o.compaction_fingerprint
JOIN paimon_compaction_preparation_starts prepare ON prepare.fingerprint=compact.fingerprint
JOIN paimon_catalog_publications parent ON parent.fingerprint=compact.parent_fingerprint
JOIN table_control_maintenance_run r ON r.run_id=compact.run_id
-- The immutable preparation start and V254 deferred publication fence verify
-- every physical stage and independent drain at the decision. Ordinary reads
-- must not scan the complete historical task/page inventory again.
WHERE h.snapshot_id>=p.snapshot_id
  AND (p.table_uuid,p.branch,p.parent_revision,p.parent_snapshot)
      =(parent.table_uuid,parent.branch,parent.reference_revision,parent.snapshot_id)
  AND r.state='SUCCEEDED' AND r.operation IN ('COMPACT','OPTIMIZE') AND r.actor=compact.actor
  AND r.version_before=compact.version_before AND r.finished_at>=r.started_at
  AND r.details->>'maintenance_tenant'=h.tenant_id
  AND r.details->>'lease_holder'=compact.lease_holder AND r.details->>'lease_epoch'=compact.lease_epoch::text
  AND r.version_after='paimon-publication-v1:'||p.reference_revision::text||':'||p.fingerprint||':'
      ||encode(a.request_digest,'hex')||':'||encode(a.membership_digest,'hex')||':'||s.member_count::text;

-- Sealed membership already fixes the exact provider version. Probe one original ordinal, and
-- require its URI, digest and size to match the immutable declaration for this publication.
CREATE VIEW paimon_publication_schema_receipts AS
SELECT p.fingerprint,p.table_uuid,p.branch,p.reference_revision AS selected_revision,
       p.snapshot_id AS selected_snapshot,k.schema_id,k.schema_fingerprint,k.schema_member_ordinal,
       s.schema_uri,s.schema_wire,s.schema_sha256,m.object_version
FROM paimon_catalog_publications p
JOIN paimon_publication_schemas k ON k.fingerprint=p.fingerprint
JOIN paimon_catalog_members m ON m.fingerprint=p.fingerprint AND m.ordinal=k.schema_member_ordinal
JOIN (
    SELECT table_uuid,branch,schema_id,schema_fingerprint,schema_uri,schema_wire,schema_sha256
      FROM paimon_catalog_initial_schemas
    UNION ALL
    SELECT table_uuid,branch,schema_id,schema_fingerprint,schema_uri,schema_wire,schema_sha256
      FROM paimon_unpublished_schema_additions
) s ON s.table_uuid=p.table_uuid AND s.branch=p.branch
   AND s.schema_id=k.schema_id AND s.schema_fingerprint=k.schema_fingerprint
   AND s.schema_uri=m.uri AND s.schema_sha256=m.sha256 AND octet_length(s.schema_wire)=m.bytes;

CREATE OR REPLACE FUNCTION dataset_public_paimon_member_accepted(m dataset_source_retention_members)
RETURNS BOOLEAN LANGUAGE SQL STABLE AS $$
    SELECT EXISTS (
        SELECT 1 FROM paimon_accepted_publication_inventory a
        JOIN paimon_publication_schema_receipts seed
          ON seed.fingerprint=a.fingerprint AND seed.table_uuid=a.table_uuid AND seed.branch=a.branch
         AND seed.selected_revision=a.selected_revision AND seed.selected_snapshot=a.selected_snapshot
         AND seed.schema_id=a.schema_id AND seed.schema_fingerprint=a.schema_fingerprint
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
