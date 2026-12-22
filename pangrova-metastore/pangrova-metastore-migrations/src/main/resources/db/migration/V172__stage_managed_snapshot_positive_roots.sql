-- Positive retention only. A Stage copy is not a Native row inventory or a storage-generation receipt.
-- A Stage destination's control-plane ID is distinct from the managed connector's physical table ID.
CREATE VIEW managed_file_stage_memberships AS
SELECT p.fingerprint,p.execution_id,p.published_version,p.manifest_sha256,p.tenant_id,
       m.import_id,m.table_id AS destination_id,m.manifest_sha256 AS import_manifest,
       m.manifest_json->>'principal' AS principal,w.binding_json AS intent,
       m.commit_identity,m.snapshot_version,m.snapshot_manifest_sha256
FROM stage_import_write_bindings w JOIN stage_import_manifests m USING(import_id)
JOIN managed_source_publications p ON p.execution_id=w.child_execution_id AND p.state='ACCEPTED'
WHERE NOT m.aborted AND m.tenant_id=p.tenant_id
  AND w.binding_json->>'childExecutionId'=w.child_execution_id
  AND w.binding_json->>'destinationTableId'=m.table_id
  AND w.binding_json->>'physicalTableId'=p.table_id
  AND w.binding_json->>'catalogName'=p.catalog_name AND w.binding_json->>'catalogIncarnation'=p.catalog_incarnation
  AND w.binding_json->'catalogRevision'=to_jsonb(p.catalog_revision)
  AND w.binding_json->>'schemaName'=p.schema_name AND w.binding_json->>'tableName'=p.table_name
  AND w.binding_json->'baseVersion'=to_jsonb(p.base_version)
  AND p.published_version-1=p.base_version;

-- The query journal can be compacted after Stage publishes. Its final exact manifest is then durable proof
-- that the existing Stage authority validated the committed redo, accepted SQL, table incarnation and row count.
-- Until that callback, require the original held acceptance, exact child redo and successful joined copy.
CREATE VIEW managed_file_stage_positive_roots AS
SELECT s.fingerprint,r.blob_tenant_scope::TEXT,r.content_sha256::TEXT,r.content_bytes
FROM managed_file_stage_memberships s
JOIN stage_import_copy_receipts r ON r.import_id=s.import_id AND r.tenant_id=s.tenant_id
JOIN stage_import_copy_admissions a ON a.nonce_sha256=r.joined_nonce_sha256 AND a.import_id=r.import_id
  AND a.source_sha256=r.source_sha256 AND a.redeemed AND a.closed_kind='RESULT' AND a.closed_succeeded
  AND a.closed_result_sha256=r.joined_result_sha256 AND a.manifest_sha256=s.import_manifest
WHERE r.blob_tenant_scope=encode(sha256(convert_to(s.tenant_id,'UTF8')),'hex')
  AND r.verified_nonce_sha256=r.joined_nonce_sha256 AND r.governed_file_uri IS NOT NULL
  AND (s.commit_identity=s.fingerprint AND s.snapshot_version=s.published_version
       AND s.snapshot_manifest_sha256=encode(s.manifest_sha256,'hex')
    OR s.commit_identity IS NULL AND EXISTS (
        SELECT 1 FROM write_commit_journal j
        JOIN query_evidence_retention h ON h.execution_id=j.query_id AND h.owner_kind='STAGE_IMPORT'
        JOIN query_state_journal q ON q.query_id=j.query_id AND q.state='QUEUED'
        WHERE j.query_id=s.execution_id AND h.owner_id=s.import_id::TEXT AND j.state='COMMITTED'
          AND j.commit_fingerprint=s.fingerprint AND j.tenant_id=s.tenant_id AND j.write_mode='INSERT'
          AND j.published_version=s.published_version AND j.manifest_sha256=s.manifest_sha256
          AND j.principal=s.principal AND q.principal=s.principal
          AND encode(sha256(convert_to(q.sql_text,'UTF8')),'hex')=s.intent->>'sqlSha256'
          AND q.idempotency_key_digest=encode(sha256(convert_to('stage-import-child:'||s.import_id,'UTF8')),'hex')
          AND q.request_fingerprint=encode(sha256(convert_to('stage-import-child-v1:'||s.import_manifest||':'
              ||(s.intent->>'sqlSha256')||':'||(s.intent->>'rowManifestSha256'),'UTF8')),'hex')
    ));

CREATE FUNCTION retain_stage_managed_snapshot_roots() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS(SELECT 1 FROM stage_import_write_bindings WHERE child_execution_id=NEW.query_id) THEN
        RETURN NEW;
    END IF;
    INSERT INTO managed_file_snapshot_blob_roots(fingerprint,blob_tenant_scope,content_sha256,content_bytes)
        SELECT fingerprint,blob_tenant_scope,content_sha256,content_bytes
        FROM managed_file_stage_positive_roots WHERE fingerprint=NEW.commit_fingerprint
        ON CONFLICT DO NOTHING;
    RETURN NEW;
END;
$$;
-- At the child commit, before Stage.publish() can release its hold. No back-end specificity is inferred:
-- the generic content identity conservatively protects all backends. Ordinary INSERTs inherit via V171.
CREATE TRIGGER managed_file_stage_child_commit AFTER UPDATE OF state ON write_commit_journal
    FOR EACH ROW WHEN (NEW.state='COMMITTED' AND OLD.state<>'COMMITTED' AND NEW.write_mode='INSERT')
    EXECUTE FUNCTION retain_stage_managed_snapshot_roots();

-- Preserve V171's immutable receipt even if it disagrees with an independent Stage observation.
-- A previously complete ancestor cannot lend completeness to its descendants after that contradiction.
CREATE TABLE managed_file_disputed_snapshot_proofs (
    fingerprint TEXT PRIMARY KEY REFERENCES managed_file_complete_snapshots(fingerprint)
);
WITH RECURSIVE disputes(fingerprint) AS (
    SELECT c.fingerprint FROM managed_file_complete_snapshots c
    JOIN managed_file_stage_positive_roots s USING(fingerprint)
    WHERE NOT EXISTS (SELECT 1 FROM managed_file_write_blob_roots r WHERE r.fingerprint=c.fingerprint
        AND r.blob_tenant_scope=s.blob_tenant_scope AND r.content_sha256=s.content_sha256 AND r.content_bytes=s.content_bytes)
    UNION
    SELECT c.fingerprint FROM disputes d JOIN managed_file_complete_snapshots c ON c.parent_fingerprint=d.fingerprint
)
INSERT INTO managed_file_disputed_snapshot_proofs SELECT fingerprint FROM disputes;
CREATE TRIGGER protect_managed_file_dispute BEFORE UPDATE OR DELETE ON managed_file_disputed_snapshot_proofs
    FOR EACH ROW EXECUTE FUNCTION reject_managed_file_evidence_mutation();
CREATE TRIGGER protect_managed_file_dispute_truncate BEFORE TRUNCATE ON managed_file_disputed_snapshot_proofs
    FOR EACH STATEMENT EXECUTE FUNCTION reject_managed_file_evidence_mutation();
CREATE OR REPLACE VIEW managed_file_snapshot_coverage AS
    SELECT a.fingerprint,CASE WHEN c.fingerprint IS NULL OR d.fingerprint IS NOT NULL
        THEN 'UNKNOWN' ELSE 'COMPLETE' END AS coverage
    FROM managed_file_snapshot_admissions a LEFT JOIN managed_file_complete_snapshots c USING(fingerprint)
    LEFT JOIN managed_file_disputed_snapshot_proofs d USING(fingerprint);

-- A future Native receipt cannot label an INSERT snapshot complete if it missed a separately proven
-- Stage write root. Leave the positive root visible, but without a complete snapshot record.
CREATE FUNCTION require_stage_roots_for_complete_snapshot() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM managed_file_disputed_snapshot_proofs WHERE fingerprint=NEW.parent_fingerprint)
        OR EXISTS (
        SELECT 1 FROM managed_file_stage_positive_roots s WHERE s.fingerprint=NEW.fingerprint
          AND NOT EXISTS (SELECT 1 FROM managed_file_write_blob_roots r WHERE r.fingerprint=s.fingerprint
              AND r.blob_tenant_scope=s.blob_tenant_scope AND r.content_sha256=s.content_sha256
              AND r.content_bytes=s.content_bytes)
    ) THEN RETURN NULL; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_file_stage_inventory_disagreement BEFORE INSERT ON managed_file_complete_snapshots
    FOR EACH ROW EXECUTE FUNCTION require_stage_roots_for_complete_snapshot();

-- Only traverse descendants of actual proved Stage roots; never enumerate the warehouse. Strictly increasing
-- version and exact incarnation/generation/URI prevent cycles, name reuse and overwrite inheritance.
CREATE INDEX managed_file_accepted_parent ON managed_source_publications(inherited_membership)
    WHERE state='ACCEPTED' AND inherited_membership IS NOT NULL;
WITH RECURSIVE reachable(fingerprint,blob_tenant_scope,content_sha256,content_bytes) AS (
    SELECT fingerprint,blob_tenant_scope,content_sha256,content_bytes FROM managed_file_stage_positive_roots
    UNION
    SELECT child.fingerprint,r.blob_tenant_scope,r.content_sha256,r.content_bytes
    FROM reachable r JOIN managed_source_publications parent USING(fingerprint)
    JOIN managed_source_publications child ON child.inherited_membership=parent.fingerprint
     AND child.state='ACCEPTED' AND child.catalog_name=parent.catalog_name
     AND child.catalog_incarnation=parent.catalog_incarnation AND child.tenant_id=parent.tenant_id
     AND child.table_id=parent.table_id AND child.generation=parent.generation AND child.dataset_uri=parent.dataset_uri
     AND child.base_version=parent.published_version AND child.published_version-1=child.base_version
)
INSERT INTO managed_file_snapshot_blob_roots(fingerprint,blob_tenant_scope,content_sha256,content_bytes)
    SELECT fingerprint,blob_tenant_scope,content_sha256,content_bytes FROM reachable ON CONFLICT DO NOTHING;
