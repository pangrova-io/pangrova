-- A V182 receipt binds the original retirement request, not its actual provider
-- observation. Do not backfill previously DELETED batches with invented evidence.
CREATE TABLE managed_source_cleanup_absence_proofs (
    cleanup_id TEXT PRIMARY KEY REFERENCES managed_source_cleanup_batches(cleanup_id),
    fingerprint TEXT NOT NULL REFERENCES managed_source_publications(fingerprint),
    exact_receipt_sha256 TEXT NOT NULL CHECK(exact_receipt_sha256 ~ '^[a-f0-9]{64}$'),
    absence_sha256 TEXT NOT NULL CHECK(absence_sha256 ~ '^[a-f0-9]{64}$'),
    member_count INTEGER NOT NULL CHECK(member_count BETWEEN 1 AND 16),
    observed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE managed_source_cleanup_absence_members (
    cleanup_id TEXT NOT NULL REFERENCES managed_source_cleanup_absence_proofs(cleanup_id),
    ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 0 AND 15),
    fingerprint TEXT NOT NULL,
    relative_path TEXT NOT NULL,
    provider TEXT NOT NULL CHECK(provider IN ('S3','OSS')),
    scope_sha256 TEXT NOT NULL CHECK(scope_sha256 ~ '^[a-f0-9]{64}$'),
    object_key TEXT NOT NULL,
    version_id TEXT NOT NULL CHECK(version_id <> '' AND version_id <> 'null'),
    size_bytes BIGINT NOT NULL CHECK(size_bytes>=0),
    checksum_sha256 TEXT NOT NULL CHECK(checksum_sha256 ~ '^[a-f0-9]{64}$'),
    observation TEXT NOT NULL CHECK(observation IN ('ALREADY_ABSENT','AFTER_DELETE_REQUEST')),
    absence_reason TEXT NOT NULL CHECK(absence_reason IN ('NO_SUCH_VERSION','NO_SUCH_KEY')),
    PRIMARY KEY(cleanup_id,ordinal),
    UNIQUE(cleanup_id,relative_path),
    FOREIGN KEY(fingerprint,relative_path) REFERENCES managed_source_objects(fingerprint,relative_path)
);

-- The filesystem result is bounded, joined and validated against the original
-- ordered exact byte receipt by the current owner. The relational view is an
-- independent completeness fence, not a substitute for the actual SDK proof.
CREATE VIEW managed_source_complete_absence_proofs AS
SELECT p.* FROM managed_source_cleanup_absence_proofs p
JOIN managed_source_cleanup_batches b USING(cleanup_id)
WHERE p.fingerprint=b.fingerprint AND p.exact_receipt_sha256=b.exact_receipt_sha256
    AND p.member_count=b.object_count
    AND p.member_count=(SELECT count(*) FROM managed_source_cleanup_absence_members m
        WHERE m.cleanup_id=p.cleanup_id)
    AND p.member_count=(SELECT count(*) FROM managed_source_objects o
        WHERE o.cleanup_id=p.cleanup_id AND o.fingerprint=p.fingerprint)
    AND p.member_count=(SELECT count(*) FROM managed_source_cleanup_absence_members m
        JOIN managed_source_objects o ON o.cleanup_id=m.cleanup_id AND o.fingerprint=m.fingerprint
            AND o.relative_path=m.relative_path AND o.exact_revision_provider=m.provider
            AND o.exact_revision_scope_sha256=m.scope_sha256 AND o.exact_revision_key=m.object_key
            AND o.exact_revision_version=m.version_id AND o.size_bytes=m.size_bytes
            AND o.winner_write_sha256=m.checksum_sha256 AND o.purpose='WINNER_SIDECAR'
        WHERE m.cleanup_id=p.cleanup_id AND m.fingerprint=p.fingerprint)
    AND NOT EXISTS (SELECT 1 FROM (
        SELECT m.ordinal,row_number() OVER (ORDER BY m.relative_path COLLATE "C")-1 AS position
        FROM managed_source_cleanup_absence_members m WHERE m.cleanup_id=p.cleanup_id
    ) ordered WHERE ordinal<>position);

CREATE FUNCTION require_pending_source_absence_batch() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM managed_source_cleanup_batches b
        WHERE b.cleanup_id=NEW.cleanup_id AND b.fingerprint=NEW.fingerprint AND b.state='DELETING'
          AND b.exact_receipt_sha256=NEW.exact_receipt_sha256 AND b.object_count=NEW.member_count
        FOR SHARE) THEN
        RAISE EXCEPTION 'Exact absence proof requires an original pending typed retirement';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER admit_pending_source_absence BEFORE INSERT ON managed_source_cleanup_absence_proofs
    FOR EACH ROW EXECUTE FUNCTION require_pending_source_absence_batch();

CREATE FUNCTION require_pending_source_absence_member() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM managed_source_cleanup_absence_proofs p
        JOIN managed_source_cleanup_batches b USING(cleanup_id)
        WHERE p.cleanup_id=NEW.cleanup_id AND p.fingerprint=NEW.fingerprint
          AND b.state='DELETING' AND NEW.ordinal<p.member_count FOR SHARE OF b) THEN
        RAISE EXCEPTION 'Exact absence member requires its pending bounded retirement';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER admit_pending_source_absence_member BEFORE INSERT ON managed_source_cleanup_absence_members
    FOR EACH ROW EXECUTE FUNCTION require_pending_source_absence_member();

CREATE FUNCTION reject_source_absence_mutation() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Exact source absence observations are immutable';
END;
$$;
CREATE TRIGGER protect_source_absence_proof BEFORE UPDATE OR DELETE ON managed_source_cleanup_absence_proofs
    FOR EACH ROW EXECUTE FUNCTION reject_source_absence_mutation();
CREATE TRIGGER protect_source_absence_proof_truncate BEFORE TRUNCATE ON managed_source_cleanup_absence_proofs
    FOR EACH STATEMENT EXECUTE FUNCTION reject_source_absence_mutation();
CREATE TRIGGER protect_source_absence_member BEFORE UPDATE OR DELETE ON managed_source_cleanup_absence_members
    FOR EACH ROW EXECUTE FUNCTION reject_source_absence_mutation();
CREATE TRIGGER protect_source_absence_member_truncate BEFORE TRUNCATE ON managed_source_cleanup_absence_members
    FOR EACH STATEMENT EXECUTE FUNCTION reject_source_absence_mutation();

-- Mixed old/new executors cannot promote typed deletion by request echo alone.
-- Legacy batches and already DELETED pre-upgrade records keep their old evidence.
CREATE FUNCTION require_proved_source_object_absence() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.cleanup_id IS NOT NULL AND OLD.exact_revision_provider IS NOT NULL THEN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Reserved exact source revision is immutable'; END IF;
        IF ROW(OLD.fingerprint,OLD.relative_path,OLD.size_bytes,OLD.purpose,OLD.cleanup_id,OLD.s3_version_id,
               OLD.exact_revision_provider,OLD.exact_revision_scope_sha256,OLD.exact_revision_key,
               OLD.exact_revision_version,OLD.winner_write_sha256)
           IS DISTINCT FROM
           ROW(NEW.fingerprint,NEW.relative_path,NEW.size_bytes,NEW.purpose,NEW.cleanup_id,NEW.s3_version_id,
               NEW.exact_revision_provider,NEW.exact_revision_scope_sha256,NEW.exact_revision_key,
               NEW.exact_revision_version,NEW.winner_write_sha256)
           OR (OLD.deleted_at IS NOT NULL AND OLD.deleted_at IS DISTINCT FROM NEW.deleted_at) THEN
            RAISE EXCEPTION 'Reserved exact source revision or terminal observation is immutable';
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    IF OLD.deleted_at IS NULL AND NEW.deleted_at IS NOT NULL
        AND NEW.exact_revision_provider IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM managed_source_complete_absence_proofs p
            WHERE p.cleanup_id=NEW.cleanup_id AND p.fingerprint=NEW.fingerprint) THEN
        RAISE EXCEPTION 'Typed source object retirement requires complete provider absence proof';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_source_object_absence BEFORE UPDATE OR DELETE ON managed_source_objects
    FOR EACH ROW EXECUTE FUNCTION require_proved_source_object_absence();

CREATE FUNCTION require_proved_source_batch_absence() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.exact_receipt_sha256 IS NOT NULL THEN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Typed source retirement is immutable'; END IF;
        IF ROW(OLD.cleanup_id,OLD.fingerprint,OLD.objects_sha256,OLD.object_count,OLD.reserved_at,
               OLD.exact_receipt_sha256)
           IS DISTINCT FROM
           ROW(NEW.cleanup_id,NEW.fingerprint,NEW.objects_sha256,NEW.object_count,NEW.reserved_at,
               NEW.exact_receipt_sha256)
           OR (OLD.state='DELETED' AND ROW(OLD.state,OLD.deleted_at)
               IS DISTINCT FROM ROW(NEW.state,NEW.deleted_at)) THEN
            RAISE EXCEPTION 'Typed source retirement identity or terminal observation is immutable';
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    IF OLD.state='DELETING' AND NEW.state='DELETED' AND NEW.exact_receipt_sha256 IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM managed_source_complete_absence_proofs p
            WHERE p.cleanup_id=NEW.cleanup_id AND p.fingerprint=NEW.fingerprint) THEN
        RAISE EXCEPTION 'Typed source retirement requires complete provider absence proof';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_source_batch_absence BEFORE UPDATE OR DELETE ON managed_source_cleanup_batches
    FOR EACH ROW EXECUTE FUNCTION require_proved_source_batch_absence();
