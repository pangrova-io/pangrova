-- Route existing physical and accepted evidence through the immutable typed owner
-- namespace. The ordinary INSERT guards of V251 and the original V217 Worker
-- acknowledgement guard remain authoritative: a recorded maintenance admission
-- has no preparation, reservation, acceptance or reclamation permission.
LOCK TABLE paimon_catalog_preparations,paimon_reserved_append_objects IN ACCESS EXCLUSIVE MODE;

ALTER TABLE paimon_catalog_preparations
    DROP CONSTRAINT paimon_catalog_preparations_fingerprint_fkey,
    ADD CONSTRAINT paimon_catalog_preparation_owner_fkey
        FOREIGN KEY (fingerprint) REFERENCES paimon_catalog_owners(fingerprint);
ALTER TABLE paimon_reserved_append_objects
    DROP CONSTRAINT paimon_reserved_append_objects_fingerprint_fkey,
    ADD CONSTRAINT paimon_reserved_append_object_owner_fkey
        FOREIGN KEY (fingerprint) REFERENCES paimon_catalog_owners(fingerprint);

-- Same immutable accepted publication projection and ordinary terminal receipt.
-- A compaction owner cannot satisfy this view; the eventual maintenance leg must
-- require its own exact format receipt, Worker drain and original terminal run.
-- Do not infer an accepted maintenance operation from its owner identity alone.
CREATE OR REPLACE VIEW paimon_accepted_publication_inventory AS
SELECT h.*,p.reference_revision AS selected_revision,p.snapshot_id AS selected_snapshot,p.fingerprint,
       a.request_digest,a.membership_digest,s.member_count
FROM paimon_catalog_publications p
JOIN paimon_catalog_heads h ON h.table_uuid=p.table_uuid AND h.branch=p.branch
JOIN paimon_catalog_preparations a ON a.fingerprint=p.fingerprint
JOIN paimon_catalog_membership_seals s ON s.fingerprint=p.fingerprint
JOIN paimon_catalog_owners o ON o.fingerprint=p.fingerprint AND o.write_fingerprint=p.fingerprint
JOIN write_commit_receipts w ON w.commit_fingerprint=o.write_fingerprint
WHERE w.state='COMMITTED' AND w.published_version=p.snapshot_id AND w.manifest_sha256=a.request_digest
  AND w.tenant_id=h.tenant_id AND w.catalog_name=h.catalog_name
  AND w.table_name=h.schema_name || '.' || h.table_name
  AND w.base_snapshot_id=CASE WHEN p.parent_snapshot=0 THEN -1 ELSE p.parent_snapshot END
  AND h.snapshot_id>=p.snapshot_id;
