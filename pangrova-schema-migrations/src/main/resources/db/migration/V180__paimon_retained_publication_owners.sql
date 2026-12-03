-- Independent owners of immutable publication roots; revocation is terminal even before a late acquire.
CREATE TABLE paimon_retained_publication_owners (
    tenant_id VARCHAR(255) NOT NULL,
    owner_id TEXT NOT NULL CHECK (octet_length(owner_id) BETWEEN 1 AND 512),
    fingerprint VARCHAR(64) NOT NULL REFERENCES paimon_catalog_publications(fingerprint),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    revoked_at TIMESTAMPTZ,
    PRIMARY KEY (tenant_id, owner_id)
);
CREATE INDEX paimon_retained_publication_active
    ON paimon_retained_publication_owners(fingerprint) WHERE revoked_at IS NULL;

CREATE FUNCTION guard_paimon_retained_owner() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'Paimon retention owner tombstones must survive late acquires';
    END IF;
    IF TG_OP='UPDATE' THEN
        IF ROW(NEW.tenant_id,NEW.owner_id,NEW.fingerprint,NEW.created_at)
           IS DISTINCT FROM ROW(OLD.tenant_id,OLD.owner_id,OLD.fingerprint,OLD.created_at)
           OR OLD.revoked_at IS NOT NULL OR NEW.revoked_at IS NULL THEN
            RAISE EXCEPTION 'Paimon retained owner can only be terminally revoked';
        END IF;
    ELSIF NOT EXISTS (
        SELECT 1 FROM paimon_catalog_publications p JOIN paimon_catalog_heads h
          ON h.table_uuid=p.table_uuid AND h.branch=p.branch
        WHERE p.fingerprint=NEW.fingerprint AND h.tenant_id=NEW.tenant_id
    ) THEN
        RAISE EXCEPTION 'Paimon retention owner is outside the accepted publication scope';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER paimon_retained_owner_transition
    BEFORE INSERT OR UPDATE OR DELETE ON paimon_retained_publication_owners
    FOR EACH ROW EXECUTE FUNCTION guard_paimon_retained_owner();
-- Revocation grants no physical expiry; V178 retains immutable publication and namespace roots.
