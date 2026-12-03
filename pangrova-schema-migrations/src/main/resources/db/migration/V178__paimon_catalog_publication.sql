-- Private storage for a catalog that is the SOLE Paimon snapshot authority.
-- Never mirror the pointer of a filesystem-managed or independently writable table.
CREATE TABLE paimon_catalog_heads (
    table_uuid UUID NOT NULL, branch TEXT NOT NULL CHECK (branch='main'),
    catalog_name VARCHAR(255) NOT NULL, catalog_incarnation VARCHAR(36) NOT NULL,
    catalog_revision BIGINT NOT NULL, tenant_id VARCHAR(255) NOT NULL,
    schema_name TEXT NOT NULL, table_name TEXT NOT NULL,
    storage_namespace TEXT NOT NULL CHECK (octet_length(storage_namespace) BETWEEN 1 AND 8192),
    table_root TEXT NOT NULL CHECK (octet_length(table_root) BETWEEN 1 AND 8192),
    schema_id BIGINT NOT NULL CHECK (schema_id >= 0),
    schema_fingerprint TEXT NOT NULL CHECK (octet_length(schema_fingerprint) BETWEEN 1 AND 8192),
    reference_revision UUID NOT NULL,
    snapshot_id BIGINT NOT NULL DEFAULT 0 CHECK (snapshot_id >= 0),
    PRIMARY KEY (table_uuid,branch),
    UNIQUE (catalog_name,catalog_incarnation,tenant_id,schema_name,table_name,branch),
    FOREIGN KEY (catalog_name,catalog_incarnation,catalog_revision)
        REFERENCES catalog_descriptor_revisions(name,incarnation_id,revision)
);
-- Each authorized journaled write can seal only one parent, SDK request and membership.
-- Binding to the permanent receipt, not redo, permits normal heavy-journal retirement.
CREATE TABLE paimon_catalog_preparations (
    fingerprint VARCHAR(64) PRIMARY KEY REFERENCES write_commit_receipts(commit_fingerprint),
    table_uuid UUID NOT NULL, branch TEXT NOT NULL, parent_revision UUID NOT NULL,
    parent_snapshot BIGINT NOT NULL CHECK(parent_snapshot >= 0),
    request_digest BYTEA NOT NULL CHECK (octet_length(request_digest)=32),
    request_wire BYTEA NOT NULL CHECK (octet_length(request_wire) BETWEEN 1 AND 4194304),
    membership_digest BYTEA NOT NULL CHECK (octet_length(membership_digest)=32),

    FOREIGN KEY (table_uuid,branch) REFERENCES paimon_catalog_heads(table_uuid,branch),
    UNIQUE (fingerprint,table_uuid,branch,parent_snapshot,parent_revision)
);
CREATE TABLE paimon_catalog_members (
    fingerprint VARCHAR(64) NOT NULL REFERENCES paimon_catalog_preparations(fingerprint),
    ordinal BIGINT NOT NULL CHECK (ordinal >= 0),
    -- Large canonical URIs/opaque provider versions need not fit in a B-tree index tuple.
    uri TEXT NOT NULL CHECK (octet_length(uri) BETWEEN 1 AND 32768),
    object_version TEXT NOT NULL CHECK (octet_length(object_version) BETWEEN 1 AND 32768 AND object_version <> 'null'),
    bytes BIGINT NOT NULL CHECK (bytes >= 0), sha256 BYTEA NOT NULL CHECK(octet_length(sha256)=32),
    PRIMARY KEY(fingerprint,ordinal)
);
CREATE TABLE paimon_catalog_membership_seals (
    fingerprint VARCHAR(64) PRIMARY KEY REFERENCES paimon_catalog_preparations(fingerprint),
    member_count BIGINT NOT NULL CHECK (member_count BETWEEN 1 AND 1048576)
);
-- A seal closes the set, including against later INSERT (not just UPDATE/DELETE).
CREATE FUNCTION guard_paimon_catalog_member_append() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM paimon_catalog_preparations WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    IF EXISTS (SELECT 1 FROM paimon_catalog_membership_seals WHERE fingerprint=NEW.fingerprint) THEN
        RAISE EXCEPTION 'Paimon catalog object membership is already sealed';
    END IF;
    IF TG_TABLE_NAME = 'paimon_catalog_membership_seals' THEN
      IF NOT EXISTS (
        SELECT 1 FROM paimon_catalog_members WHERE fingerprint=NEW.fingerprint HAVING
            count(*) = NEW.member_count AND min(ordinal)=0 AND max(ordinal)=NEW.member_count-1
    ) THEN RAISE EXCEPTION 'Incomplete Paimon catalog object membership'; END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER paimon_member_append BEFORE INSERT ON paimon_catalog_members
    FOR EACH ROW EXECUTE FUNCTION guard_paimon_catalog_member_append();
CREATE TRIGGER paimon_close_membership BEFORE INSERT ON paimon_catalog_membership_seals
    FOR EACH ROW EXECUTE FUNCTION guard_paimon_catalog_member_append();
CREATE TABLE paimon_catalog_publications (
    fingerprint VARCHAR(64) PRIMARY KEY REFERENCES paimon_catalog_membership_seals(fingerprint),
    table_uuid UUID NOT NULL, branch TEXT NOT NULL,
    parent_revision UUID NOT NULL, parent_snapshot BIGINT NOT NULL,
    reference_revision UUID NOT NULL UNIQUE,
    snapshot_id BIGINT NOT NULL CHECK (snapshot_id=parent_snapshot+1),
    accepted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(fingerprint,table_uuid,branch,parent_snapshot,parent_revision)
        REFERENCES paimon_catalog_preparations(fingerprint,table_uuid,branch,parent_snapshot,parent_revision),
    UNIQUE (table_uuid,branch,parent_revision), UNIQUE(table_uuid,branch,reference_revision,snapshot_id)
);
-- A nonempty head must point to an accepted, retained publication, never a staged candidate.
ALTER TABLE paimon_catalog_heads ADD COLUMN accepted_revision UUID;
ALTER TABLE paimon_catalog_heads ADD CHECK ((snapshot_id = 0) = (accepted_revision IS NULL));
ALTER TABLE paimon_catalog_heads ADD CONSTRAINT paimon_catalog_head_publication
    FOREIGN KEY (table_uuid,branch,accepted_revision,snapshot_id)
    REFERENCES paimon_catalog_publications(table_uuid,branch,reference_revision,snapshot_id)
    DEFERRABLE INITIALLY DEFERRED;
CREATE FUNCTION reject_paimon_catalog_evidence_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Paimon catalog evidence is immutable; no expiry protocol is installed';
END;
$$;
CREATE TRIGGER paimon_catalog_preparation_immutable BEFORE UPDATE OR DELETE ON paimon_catalog_preparations
    FOR EACH ROW EXECUTE FUNCTION reject_paimon_catalog_evidence_mutation();
CREATE TRIGGER paimon_catalog_member_immutable BEFORE UPDATE OR DELETE ON paimon_catalog_members
    FOR EACH ROW EXECUTE FUNCTION reject_paimon_catalog_evidence_mutation();
CREATE TRIGGER paimon_catalog_publication_immutable BEFORE UPDATE OR DELETE ON paimon_catalog_publications
    FOR EACH ROW EXECUTE FUNCTION reject_paimon_catalog_evidence_mutation();
CREATE TRIGGER paimon_membership_seal_immutable BEFORE UPDATE OR DELETE ON paimon_catalog_membership_seals
    FOR EACH ROW EXECUTE FUNCTION reject_paimon_catalog_evidence_mutation();

-- Main-only until the journal carries a branch. A hash collision here merely refuses registration;
-- authorization and CAS always compare the complete, trusted namespace and root, never these hashes.
CREATE UNIQUE INDEX paimon_catalog_exclusive_root ON paimon_catalog_heads
    (md5(storage_namespace),md5(table_root));
CREATE FUNCTION guard_paimon_catalog_head_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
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
CREATE TRIGGER paimon_catalog_head_current BEFORE UPDATE OR DELETE ON paimon_catalog_heads
    FOR EACH ROW EXECUTE FUNCTION guard_paimon_catalog_head_transition();
