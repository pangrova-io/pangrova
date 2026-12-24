-- Drain old legacy Native cleanup owners before deploying the single typed Worker route.
-- Existing untyped DELETING/DELETED receipts retain their original rows and still prevent unsafe new pins.
-- An untyped version alone is not a qualified original byte/route receipt and never authorizes a new deletion.
CREATE INDEX managed_source_legacy_reclaim_identity ON managed_source_objects(md5(s3_version_id))
    WHERE cleanup_id IS NOT NULL AND exact_revision_provider IS NULL AND s3_version_id IS NOT NULL;

CREATE OR REPLACE VIEW managed_source_cleanup_holds AS
SELECT p.fingerprint, p.execution_id, p.dataset_uri, o.relative_path, o.size_bytes,
       o.purpose, o.cleanup_id,
       CASE WHEN o.s3_version_id IS NULL THEN 'MISSING_STORAGE_GENERATION'::TEXT
            WHEN p.exact_receipt_protocol IS DISTINCT FROM 3 OR o.winner_write_sha256 IS NULL
                THEN 'TYPED_RECLAIM_QUALIFICATION_REQUIRED'::TEXT
            WHEN p.exact_objects_sha256 IS NULL OR p.object_count IS NULL OR p.registered_count<>p.object_count
                THEN 'EXACT_INVENTORY_NOT_SEALED'::TEXT
            WHEN o.cleanup_id IS NOT NULL THEN 'EXACT_RECLAIM_ACK_PENDING'::TEXT
            ELSE 'SOURCE_PREPARATION_NOT_DRAINED'::TEXT END AS reason
FROM managed_source_objects o
JOIN managed_source_publications p ON p.fingerprint=o.fingerprint
WHERE o.deleted_at IS NULL
  AND (o.s3_version_id IS NULL OR p.exact_receipt_protocol IS DISTINCT FROM 3 OR o.winner_write_sha256 IS NULL
       OR p.exact_objects_sha256 IS NULL OR p.object_count IS NULL OR p.registered_count<>p.object_count
       OR o.cleanup_id IS NOT NULL
       OR EXISTS (SELECT 1 FROM managed_source_prepare_invocations i
            WHERE i.fingerprint=p.fingerprint AND i.state<>'DRAINED'))
  AND (p.state='ABORTED' OR (p.state='ACCEPTED' AND o.purpose='WINNER_SIDECAR'));

-- Keep original historical receipts readable but never let an old Coordinator issue a new unqualified
-- reservation, attach new membership, or claim a new terminal provider observation after this cutover.
CREATE FUNCTION guard_unqualified_source_cleanup_batch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' AND NEW.exact_receipt_sha256 IS NULL THEN
        RAISE EXCEPTION 'Historical source cleanup requires original typed provider evidence';
    END IF;
    IF TG_OP='DELETE' THEN
        IF OLD.exact_receipt_sha256 IS NULL THEN
            RAISE EXCEPTION 'Historical source cleanup evidence is held';
        END IF;
        RETURN OLD;
    END IF;
    IF TG_OP='UPDATE' AND OLD.exact_receipt_sha256 IS NULL AND NEW IS DISTINCT FROM OLD THEN
        RAISE EXCEPTION 'Historical source cleanup evidence is held';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_unqualified_source_cleanup_batch BEFORE INSERT OR UPDATE OR DELETE
    ON managed_source_cleanup_batches FOR EACH ROW EXECUTE FUNCTION guard_unqualified_source_cleanup_batch();

CREATE FUNCTION guard_unqualified_source_cleanup_member() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.winner_write_sha256 IS NULL AND
        (NEW.cleanup_id IS DISTINCT FROM OLD.cleanup_id OR NEW.deleted_at IS DISTINCT FROM OLD.deleted_at) THEN
        RAISE EXCEPTION 'Historical source cleanup membership is held';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_unqualified_source_cleanup_member BEFORE UPDATE OF cleanup_id,deleted_at
    ON managed_source_objects FOR EACH ROW EXECUTE FUNCTION guard_unqualified_source_cleanup_member();
