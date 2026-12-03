-- Dataset owners reference the original immutable V194 accepted publication.
-- No Iceberg tags, mutable SDK pointer updates or physical reclamation authority.
CREATE TABLE iceberg_retained_publication_owners (
    tenant_id VARCHAR(255) NOT NULL,
    owner_id VARCHAR(255) NOT NULL CHECK (
        owner_id ~ '^training-dataset:[0-9a-f]{64}:generation:0:attempt:dataset-v1$'),
    fingerprint VARCHAR(64) NOT NULL REFERENCES iceberg_catalog_publications(fingerprint),
    acquired BOOLEAN NOT NULL,
    revoked_at TIMESTAMPTZ,
    PRIMARY KEY (tenant_id,owner_id),
    CHECK (acquired OR revoked_at IS NOT NULL)
);
CREATE INDEX iceberg_retained_publication_active_owners
    ON iceberg_retained_publication_owners(fingerprint) WHERE acquired AND revoked_at IS NULL;

CREATE FUNCTION guard_iceberg_retained_publication_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'Iceberg retained owner evidence is permanent';
    END IF;
    IF TG_OP='INSERT' THEN
        IF NOT EXISTS (
            SELECT 1 FROM iceberg_catalog_publications a
            JOIN write_commit_reserved_objects s ON s.reservation=a.metadata_slot AND s.fingerprint=a.fingerprint
            JOIN write_commit_receipts r ON r.commit_fingerprint=a.fingerprint
            WHERE a.fingerprint=NEW.fingerprint AND s.tenant_id=NEW.tenant_id
                AND s.provider='S3' AND s.state='VERIFIED' AND r.state='COMMITTED'
                AND r.published_version=a.snapshot_id AND r.manifest_sha256=a.membership_sha256
        ) THEN
            RAISE EXCEPTION 'Iceberg retained owner requires its original accepted publication';
        END IF;
        IF NEW.acquired=(NEW.revoked_at IS NOT NULL) THEN
            RAISE EXCEPTION 'Iceberg retained owner must begin active or as an uncertain tombstone';
        END IF;
        RETURN NEW;
    END IF;
    IF ROW(NEW.tenant_id,NEW.owner_id,NEW.fingerprint,NEW.acquired)
           IS DISTINCT FROM ROW(OLD.tenant_id,OLD.owner_id,OLD.fingerprint,OLD.acquired)
       OR NOT OLD.acquired OR OLD.revoked_at IS NOT NULL OR NEW.revoked_at IS NULL THEN
        RAISE EXCEPTION 'Iceberg retained owner only permits terminal retirement';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER iceberg_retained_publication_owner_guard
BEFORE INSERT OR UPDATE OR DELETE ON iceberg_retained_publication_owners
FOR EACH ROW EXECUTE FUNCTION guard_iceberg_retained_publication_owner();
CREATE TRIGGER iceberg_retained_publication_owner_no_truncate
BEFORE TRUNCATE ON iceberg_retained_publication_owners
FOR EACH STATEMENT EXECUTE FUNCTION reject_write_commit_journal_truncate();
