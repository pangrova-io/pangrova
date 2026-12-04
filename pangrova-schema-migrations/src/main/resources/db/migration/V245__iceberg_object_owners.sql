-- A common immutable physical owner reference, not another write journal or object ledger.
-- V192 retains its existing uniqueness, admission/transition triggers and physical receipts.
-- V194 accepted publication still requires an ordinary write receipt. No maintenance slot is admitted yet.
CREATE TABLE iceberg_object_owners (
    fingerprint VARCHAR(64) PRIMARY KEY CHECK(fingerprint ~ '^[0-9a-f]{64}$'),
    write_fingerprint VARCHAR(64) UNIQUE REFERENCES write_commit_receipts(commit_fingerprint),
    compaction_fingerprint VARCHAR(64) UNIQUE REFERENCES iceberg_compaction_admissions(fingerprint),
    CHECK((write_fingerprint IS NOT NULL)<>(compaction_fingerprint IS NOT NULL)),
    CHECK(fingerprint=COALESCE(write_fingerprint,compaction_fingerprint))
);

-- Acquire the V192 lock required by ALTER TABLE before backfilling, without a lock upgrade window.
-- Keep V244 admission inserts outside the backfill and trigger installation transaction.
LOCK TABLE write_commit_reserved_objects IN ACCESS EXCLUSIVE MODE;
LOCK TABLE iceberg_compaction_admissions IN SHARE ROW EXCLUSIVE MODE;
INSERT INTO iceberg_object_owners(fingerprint,write_fingerprint)
SELECT DISTINCT fingerprint,fingerprint FROM write_commit_reserved_objects;
INSERT INTO iceberg_object_owners(fingerprint,compaction_fingerprint)
SELECT fingerprint,fingerprint FROM iceberg_compaction_admissions;

CREATE FUNCTION guard_iceberg_object_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN
        RAISE EXCEPTION 'Iceberg physical owner identity is immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER iceberg_object_owner_immutable
BEFORE UPDATE OR DELETE ON iceberg_object_owners
FOR EACH ROW EXECUTE FUNCTION guard_iceberg_object_owner();
CREATE TRIGGER iceberg_object_owner_no_truncate
BEFORE TRUNCATE ON iceberg_object_owners
FOR EACH STATEMENT EXECUTE FUNCTION reject_write_commit_journal_truncate();

-- Ordinary writes register the same existing receipt before entering the unchanged V192 trigger.
-- The registry insert is rolled back with the physical slot if its original DML admission fails.
CREATE FUNCTION register_iceberg_write_object_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM iceberg_object_owners o
                   WHERE o.fingerprint=NEW.fingerprint AND o.write_fingerprint=NEW.fingerprint) THEN
        INSERT INTO iceberg_object_owners(fingerprint,write_fingerprint)
        SELECT r.commit_fingerprint,r.commit_fingerprint FROM write_commit_receipts r
        WHERE r.commit_fingerprint=NEW.fingerprint ON CONFLICT(fingerprint) DO NOTHING;
        IF NOT EXISTS (SELECT 1 FROM iceberg_object_owners o
                       WHERE o.fingerprint=NEW.fingerprint AND o.write_fingerprint=NEW.fingerprint) THEN
            RAISE EXCEPTION 'Iceberg physical slot requires its original ordinary write owner';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER write_reserved_object_register_owner
BEFORE INSERT ON write_commit_reserved_objects
FOR EACH ROW EXECUTE FUNCTION register_iceberg_write_object_owner();

-- A recorded maintenance input owns its registry identity, but no physical slot, ACK or publication.
CREATE FUNCTION register_iceberg_compaction_object_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO iceberg_object_owners(fingerprint,compaction_fingerprint)
    VALUES(NEW.fingerprint,NEW.fingerprint);
    RETURN NEW;
END;
$$;
CREATE TRIGGER iceberg_compaction_admission_owner
AFTER INSERT ON iceberg_compaction_admissions
FOR EACH ROW EXECUTE FUNCTION register_iceberg_compaction_object_owner();

-- Replace only the direct ordinary owner foreign key. All original physical rows and their
-- original write receipt relationships remain through the immutable registry's write_fingerprint FK.
ALTER TABLE write_commit_reserved_objects
    DROP CONSTRAINT write_commit_reserved_objects_fingerprint_fkey,
    ADD CONSTRAINT write_reserved_object_owner_fkey
        FOREIGN KEY (fingerprint) REFERENCES iceberg_object_owners(fingerprint);
