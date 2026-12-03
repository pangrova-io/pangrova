-- Same PostgreSQL SDK JDBC catalog authority. No copied object receipt or parallel journal.
-- Only a private SDK-proven append closure over original V192 VERIFIED slots is admitted.
CREATE TABLE iceberg_catalog_publications (
    fingerprint VARCHAR(64) PRIMARY KEY REFERENCES write_commit_receipts(commit_fingerprint),
    catalog_schema VARCHAR(63) NOT NULL CHECK (catalog_schema ~ '^[a-z_][a-z0-9_]{0,62}$'),
    parent_fingerprint VARCHAR(64) UNIQUE REFERENCES iceberg_catalog_publications(fingerprint),
    base_slot UUID NOT NULL UNIQUE REFERENCES write_commit_reserved_objects(reservation),
    metadata_slot UUID NOT NULL UNIQUE REFERENCES write_commit_reserved_objects(reservation),
    snapshot_id BIGINT NOT NULL CHECK(snapshot_id>0),
    sequence_number BIGINT NOT NULL CHECK(sequence_number>0),
    membership_sha256 BYTEA NOT NULL CHECK(octet_length(membership_sha256)=32),
    member_count BIGINT NOT NULL CHECK(member_count BETWEEN 1 AND 100000),
    CHECK(base_slot<>metadata_slot),
    CHECK((parent_fingerprint IS NULL AND sequence_number=1) OR parent_fingerprint IS NOT NULL)
);
CREATE TABLE iceberg_catalog_publication_members (
    fingerprint VARCHAR(64) NOT NULL REFERENCES iceberg_catalog_publications(fingerprint),
    reservation UUID NOT NULL REFERENCES write_commit_reserved_objects(reservation),
    PRIMARY KEY(fingerprint,reservation)
);

CREATE FUNCTION guard_iceberg_catalog_publication() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN RAISE EXCEPTION 'Iceberg accepted publication evidence is immutable'; END IF;
    IF NOT EXISTS (
        SELECT 1 FROM write_commit_reserved_objects n
        JOIN write_commit_reserved_objects b ON b.reservation=NEW.base_slot
        JOIN write_commit_journal w ON w.commit_fingerprint=n.fingerprint
        WHERE n.reservation=NEW.metadata_slot AND n.fingerprint=NEW.fingerprint
          AND n.state='VERIFIED' AND b.state='VERIFIED'
          AND n.control_table_id=b.control_table_id AND n.format_table_uuid=b.format_table_uuid
          AND n.catalog_name=b.catalog_name AND n.catalog_incarnation=b.catalog_incarnation
          AND n.catalog_revision=b.catalog_revision AND n.schema_name=b.schema_name AND n.table_name=b.table_name
          AND n.provider=b.provider AND n.storage_scope=b.storage_scope AND n.table_root=b.table_root
          AND w.state='PENDING' AND w.publication_started AND w.write_mode='INSERT'
          AND ((NEW.parent_fingerprint IS NULL AND n.base_snapshot=-1 AND b.fingerprint=n.fingerprint)
            OR EXISTS (SELECT 1 FROM iceberg_catalog_publications p
                       WHERE p.fingerprint=NEW.parent_fingerprint AND p.metadata_slot=NEW.base_slot
                         AND p.snapshot_id=n.base_snapshot AND p.sequence_number=NEW.sequence_number-1))
    ) THEN RAISE EXCEPTION 'Iceberg publication requires its original verified SDK slots'; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER iceberg_catalog_publication_immutable
BEFORE INSERT OR UPDATE OR DELETE ON iceberg_catalog_publications
FOR EACH ROW EXECUTE FUNCTION guard_iceberg_catalog_publication();

CREATE FUNCTION guard_iceberg_catalog_publication_member() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN RAISE EXCEPTION 'Iceberg exact member evidence is immutable'; END IF;
    IF NOT EXISTS (
        SELECT 1 FROM iceberg_catalog_publications a
        JOIN write_commit_journal w ON w.commit_fingerprint=a.fingerprint
        JOIN write_commit_reserved_objects s ON s.reservation=NEW.reservation
        WHERE a.fingerprint=NEW.fingerprint AND w.state='PENDING' AND w.publication_started
          AND s.state='VERIFIED'
          AND (s.fingerprint=a.fingerprint OR EXISTS (
              SELECT 1 FROM iceberg_catalog_publication_members p
              WHERE p.fingerprint=a.parent_fingerprint AND p.reservation=s.reservation))
    ) THEN RAISE EXCEPTION 'Iceberg member must inherit or originate in the same verified publication'; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER iceberg_catalog_member_immutable
BEFORE INSERT OR UPDATE OR DELETE ON iceberg_catalog_publication_members
FOR EACH ROW EXECUTE FUNCTION guard_iceberg_catalog_publication_member();
CREATE TRIGGER iceberg_catalog_publication_no_truncate
BEFORE TRUNCATE ON iceberg_catalog_publications
FOR EACH STATEMENT EXECUTE FUNCTION reject_write_commit_journal_truncate();
CREATE TRIGGER iceberg_catalog_member_no_truncate
BEFORE TRUNCATE ON iceberg_catalog_publication_members
FOR EACH STATEMENT EXECUTE FUNCTION reject_write_commit_journal_truncate();

-- The SDK table is created by the actual SDK, not by this migration. The deferred check
-- runs only when this private same-PG cohort inserts an accepted publication.
CREATE FUNCTION verify_iceberg_catalog_publication_atomic() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    n write_commit_reserved_objects%ROWTYPE;
    b write_commit_reserved_objects%ROWTYPE;
    pointer_matches INTEGER;
BEGIN
    SELECT * INTO STRICT n FROM write_commit_reserved_objects WHERE reservation=NEW.metadata_slot;
    SELECT * INTO STRICT b FROM write_commit_reserved_objects WHERE reservation=NEW.base_slot;
    IF NOT EXISTS (
        SELECT 1 FROM write_commit_receipts r WHERE r.commit_fingerprint=NEW.fingerprint
          AND r.state='COMMITTED' AND r.published_version=NEW.snapshot_id
          AND r.manifest_sha256=NEW.membership_sha256
    ) OR NEW.member_count<>(SELECT count(*) FROM iceberg_catalog_publication_members m
                              WHERE m.fingerprint=NEW.fingerprint)
      OR NOT EXISTS (SELECT 1 FROM iceberg_catalog_publication_members m
                        WHERE m.fingerprint=NEW.fingerprint AND m.reservation=NEW.metadata_slot)
    THEN RAISE EXCEPTION 'Iceberg exact closure and journal must commit together'; END IF;
    EXECUTE format('SELECT count(*) FROM %I.iceberg_tables WHERE catalog_name=$1 AND table_namespace=$2 '
                   'AND table_name=$3 AND metadata_location=$4 AND previous_metadata_location=$5 '
                   'AND (iceberg_type=''TABLE'' OR iceberg_type IS NULL)', NEW.catalog_schema)
      INTO pointer_matches USING n.catalog_name,n.schema_name,n.table_name,n.uri,b.uri;
    IF pointer_matches<>1 THEN RAISE EXCEPTION 'Iceberg SDK pointer and journal must commit together'; END IF;
    RETURN NEW;
END;
$$;
CREATE CONSTRAINT TRIGGER iceberg_catalog_publication_atomic
AFTER INSERT ON iceberg_catalog_publications DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION verify_iceberg_catalog_publication_atomic();
