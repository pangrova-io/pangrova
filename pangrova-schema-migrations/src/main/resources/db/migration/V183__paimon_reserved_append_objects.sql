-- Private catalog-owned append ingress. Physical names are never reused, even if an execution aborts.
CREATE TABLE paimon_reserved_append_objects (
    reservation UUID PRIMARY KEY,
    fingerprint VARCHAR(64) NOT NULL REFERENCES write_commit_receipts(commit_fingerprint),
    table_uuid UUID NOT NULL, branch TEXT NOT NULL CHECK (branch='main'),
    parent_revision UUID NOT NULL, parent_snapshot BIGINT NOT NULL CHECK (parent_snapshot>=0),
    provider TEXT NOT NULL CHECK(provider IN ('S3','OSS')),
    storage_scope VARCHAR(64) NOT NULL CHECK(storage_scope ~ '^[0-9a-f]{64}$'),
    uri TEXT NOT NULL CHECK(octet_length(uri) BETWEEN 1 AND 8192),
    object_key TEXT NOT NULL CHECK(octet_length(object_key) BETWEEN 1 AND 1024),
    bytes BIGINT NOT NULL CHECK(bytes>=0),
    sha256 BYTEA NOT NULL CHECK(octet_length(sha256)=32),
    state TEXT NOT NULL DEFAULT 'RESERVED' CHECK(state IN ('RESERVED','STARTED','ACKNOWLEDGED','VERIFIED')),
    object_version TEXT CHECK(octet_length(object_version) BETWEEN 1 AND 1024 AND object_version<>'null'),
    FOREIGN KEY(table_uuid,branch) REFERENCES paimon_catalog_heads(table_uuid,branch),
    CHECK ((state IN ('ACKNOWLEDGED','VERIFIED')) = (object_version IS NOT NULL))
);
-- Unique hashed keys are bounded B-tree entries; conservative collision denial is safe.
-- The URI constraint also prevents aliasing a physical path across multiple Paimon credential/route names.
CREATE UNIQUE INDEX paimon_append_object_scope_key
    ON paimon_reserved_append_objects(storage_scope,md5(object_key));
CREATE UNIQUE INDEX paimon_append_object_canonical_uri
    ON paimon_reserved_append_objects(provider,md5(uri));
CREATE INDEX paimon_member_canonical_uri ON paimon_catalog_members(md5(uri));
CREATE INDEX paimon_append_object_intent ON paimon_reserved_append_objects(fingerprint);
CREATE FUNCTION guard_paimon_reserved_object_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.state<>'RESERVED' OR NEW.object_version IS NOT NULL THEN
            RAISE EXCEPTION 'Paimon object must be reserved before physical submission';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'Paimon submission uncertainty is retained; no deletion authority';
    END IF;
    IF ROW(NEW.reservation,NEW.fingerprint,NEW.table_uuid,NEW.branch,NEW.parent_revision,NEW.parent_snapshot,
           NEW.provider,NEW.storage_scope,NEW.uri,NEW.object_key,NEW.bytes,NEW.sha256)
        IS DISTINCT FROM ROW(OLD.reservation,OLD.fingerprint,OLD.table_uuid,OLD.branch,OLD.parent_revision,
           OLD.parent_snapshot,OLD.provider,OLD.storage_scope,OLD.uri,OLD.object_key,OLD.bytes,OLD.sha256)
        OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED')
            OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
            OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND NEW.object_version=OLD.object_version))
    THEN
        RAISE EXCEPTION 'Illegal Paimon reserved object transition';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER paimon_reserved_object_transition
BEFORE INSERT OR UPDATE OR DELETE ON paimon_reserved_append_objects
FOR EACH ROW EXECUTE FUNCTION guard_paimon_reserved_object_transition();
