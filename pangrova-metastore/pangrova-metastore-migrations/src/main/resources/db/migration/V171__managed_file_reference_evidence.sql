-- Positive FILE evidence is retention-only, never authority to read or delete a blob.
-- Old writes and every write without a qualified actual winner inventory remain UNKNOWN.
CREATE TABLE managed_file_reachability_policy (
    singleton BOOLEAN PRIMARY KEY CHECK(singleton),
    legacy_unknown BOOLEAN NOT NULL CHECK(legacy_unknown),
    physical_gc_enabled BOOLEAN NOT NULL CHECK(NOT physical_gc_enabled)
);
INSERT INTO managed_file_reachability_policy VALUES (TRUE,TRUE,FALSE);

CREATE TABLE managed_file_write_admissions (
    fingerprint TEXT PRIMARY KEY CHECK(fingerprint ~ '^[0-9a-f]{64}$'),
    execution_id TEXT NOT NULL, tenant_id TEXT NOT NULL, catalog_name TEXT NOT NULL, table_name TEXT NOT NULL,
    base_snapshot_id BIGINT NOT NULL, write_mode TEXT NOT NULL,
    winner_count INTEGER NOT NULL CHECK(winner_count>=0),
    winners_sha256 TEXT NOT NULL CHECK(winners_sha256 ~ '^[0-9a-f]{64}$'),
    admitted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE FUNCTION managed_file_winners_sha256(fragments BYTEA[]) RETURNS TEXT
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT encode(sha256(convert_to(COALESCE(string_agg(encode(sha256(f.fragment),'hex'),''
        ORDER BY f.ordinal),''),'UTF8')),'hex')
    FROM unnest(fragments) WITH ORDINALITY f(fragment,ordinal)
$$;
INSERT INTO managed_file_write_admissions
    (fingerprint,execution_id,tenant_id,catalog_name,table_name,base_snapshot_id,write_mode,winner_count,winners_sha256)
    SELECT commit_fingerprint,query_id,tenant_id,catalog_name,table_name,base_snapshot_id,
           COALESCE(write_mode,''),cardinality(fragments),managed_file_winners_sha256(fragments)
    FROM write_commit_journal;

CREATE FUNCTION retain_managed_file_write_admission() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    actual_winner_count INTEGER := cardinality(NEW.fragments);
    winners_hash TEXT := managed_file_winners_sha256(NEW.fragments);
BEGIN
    INSERT INTO managed_file_write_admissions
        (fingerprint,execution_id,tenant_id,catalog_name,table_name,base_snapshot_id,write_mode,
         winner_count,winners_sha256)
    VALUES (NEW.commit_fingerprint,NEW.query_id,NEW.tenant_id,NEW.catalog_name,NEW.table_name,NEW.base_snapshot_id,
            COALESCE(NEW.write_mode,''),actual_winner_count,winners_hash)
    ON CONFLICT DO NOTHING;
    IF NOT EXISTS (
        SELECT 1 FROM managed_file_write_admissions a WHERE a.fingerprint=NEW.commit_fingerprint
          AND a.execution_id=NEW.query_id AND a.tenant_id=NEW.tenant_id AND a.catalog_name=NEW.catalog_name
          AND a.table_name=NEW.table_name AND a.base_snapshot_id=NEW.base_snapshot_id
          AND a.write_mode=COALESCE(NEW.write_mode,'') AND a.winner_count=actual_winner_count
          AND a.winners_sha256=winners_hash
    ) THEN RAISE EXCEPTION 'Managed FILE write admission replay differs'; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_file_write_admission AFTER INSERT ON write_commit_journal
    FOR EACH ROW EXECUTE FUNCTION retain_managed_file_write_admission();

-- A separate immutable fulfillment preserves UNKNOWN admission history. The producer must
-- first prove actual Native observations for every elected winner, not inspect query input.
CREATE TABLE managed_file_verified_write_inventories (
    fingerprint TEXT PRIMARY KEY REFERENCES managed_file_write_admissions(fingerprint),
    inventory_sha256 TEXT NOT NULL CHECK(inventory_sha256 ~ '^[0-9a-f]{64}$'),
    inspected_rows BIGINT NOT NULL CHECK(inspected_rows>=0),
    object_count INTEGER NOT NULL CHECK(object_count>=0),
    verified_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE managed_file_verified_attempts (
    fingerprint TEXT NOT NULL REFERENCES managed_file_verified_write_inventories(fingerprint),
    winner_ordinal INTEGER NOT NULL CHECK(winner_ordinal>=0),
    fragment_sha256 TEXT NOT NULL CHECK(fragment_sha256 ~ '^[0-9a-f]{64}$'),
    attempt_sha256 TEXT NOT NULL CHECK(attempt_sha256 ~ '^[0-9a-f]{64}$'),
    receipt_sha256 TEXT NOT NULL CHECK(receipt_sha256 ~ '^[0-9a-f]{64}$'),
    inspected_rows BIGINT NOT NULL CHECK(inspected_rows>=0),
    object_count INTEGER NOT NULL CHECK(object_count>=0),
    PRIMARY KEY(fingerprint,winner_ordinal),
    UNIQUE(fingerprint,attempt_sha256),
    UNIQUE(fingerprint,fragment_sha256)
);
CREATE TABLE managed_file_write_blob_roots (
    fingerprint TEXT NOT NULL REFERENCES managed_file_verified_write_inventories(fingerprint),
    blob_tenant_scope TEXT NOT NULL CHECK(blob_tenant_scope ~ '^[0-9a-f]{64}$'),
    content_sha256 TEXT NOT NULL CHECK(content_sha256 ~ '^[0-9a-f]{64}$'),
    content_bytes BIGINT NOT NULL CHECK(content_bytes>=0),
    PRIMARY KEY(fingerprint,blob_tenant_scope,content_sha256,content_bytes)
);

-- A partially persisted or non-contiguous receipt is never complete, even if its header exists.
CREATE VIEW managed_file_complete_write_inventories AS
    SELECT v.* FROM managed_file_verified_write_inventories v
    JOIN managed_file_write_admissions a USING(fingerprint)
    JOIN LATERAL (
        SELECT count(*) AS winners,min(winner_ordinal) AS first_ordinal,max(winner_ordinal) AS last_ordinal,
            sum(inspected_rows) AS inspected_rows,
            encode(sha256(convert_to(COALESCE(string_agg(fragment_sha256,''
                ORDER BY winner_ordinal),''),'UTF8')),'hex') AS winners_sha256
        FROM managed_file_verified_attempts WHERE fingerprint=v.fingerprint
    ) evidence ON TRUE
    WHERE a.winner_count>0 AND evidence.winners=a.winner_count AND evidence.first_ordinal=0
      AND evidence.last_ordinal=a.winner_count-1 AND evidence.winners_sha256=a.winners_sha256
      AND evidence.inspected_rows=v.inspected_rows
      AND v.object_count=(SELECT count(*) FROM managed_file_write_blob_roots WHERE fingerprint=v.fingerprint);

-- Snapshot identity is the existing exact accepted managed-source membership, never a name-derived table ID.
CREATE TABLE managed_file_snapshot_admissions (
    fingerprint TEXT PRIMARY KEY REFERENCES managed_source_publications(fingerprint),
    admitted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
INSERT INTO managed_file_snapshot_admissions(fingerprint)
    SELECT fingerprint FROM managed_source_publications WHERE state='ACCEPTED';
CREATE FUNCTION retain_managed_file_snapshot_admission() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state='ACCEPTED' THEN
        INSERT INTO managed_file_snapshot_admissions(fingerprint) VALUES (NEW.fingerprint)
        ON CONFLICT DO NOTHING;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_file_snapshot_admission AFTER INSERT OR UPDATE OF state ON managed_source_publications
    FOR EACH ROW EXECUTE FUNCTION retain_managed_file_snapshot_admission();

CREATE TABLE managed_file_snapshot_blob_roots (
    fingerprint TEXT NOT NULL REFERENCES managed_file_snapshot_admissions(fingerprint),
    blob_tenant_scope TEXT NOT NULL CHECK(blob_tenant_scope ~ '^[0-9a-f]{64}$'),
    content_sha256 TEXT NOT NULL CHECK(content_sha256 ~ '^[0-9a-f]{64}$'),
    content_bytes BIGINT NOT NULL CHECK(content_bytes>=0),
    PRIMARY KEY(fingerprint,blob_tenant_scope,content_sha256,content_bytes)
);
CREATE INDEX managed_file_snapshot_blob_lookup ON managed_file_snapshot_blob_roots
    (blob_tenant_scope,content_sha256,content_bytes);
CREATE TABLE managed_file_complete_snapshots (
    fingerprint TEXT PRIMARY KEY REFERENCES managed_file_snapshot_admissions(fingerprint),
    write_inventory_sha256 TEXT NOT NULL CHECK(write_inventory_sha256 ~ '^[0-9a-f]{64}$'),
    parent_fingerprint TEXT REFERENCES managed_file_complete_snapshots(fingerprint),
    completed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- The source catalog accepts its exact manifest and commits redo on one connection.
-- Reuse that atomic publication fact; generic or older formats without it stay UNKNOWN.
CREATE FUNCTION retain_managed_file_committed_snapshot() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    s managed_source_publications%ROWTYPE;
    verified managed_file_verified_write_inventories%ROWTYPE;
    parent_rows BIGINT;
    complete BOOLEAN := FALSE;
BEGIN
    IF NEW.state<>'COMMITTED' OR OLD.state='COMMITTED' THEN RETURN NEW; END IF;
    SELECT * INTO s FROM managed_source_publications
        WHERE fingerprint=NEW.commit_fingerprint AND state='ACCEPTED';
    IF NOT FOUND THEN RETURN NEW; END IF;
    IF s.execution_id<>NEW.query_id OR s.tenant_id<>NEW.tenant_id OR s.catalog_name<>NEW.catalog_name
        OR s.schema_name||'.'||s.table_name<>NEW.table_name OR s.base_version<>NEW.base_snapshot_id
        OR s.published_version IS DISTINCT FROM NEW.published_version
        OR s.manifest_sha256 IS DISTINCT FROM NEW.manifest_sha256 THEN
        RAISE EXCEPTION 'Managed FILE snapshot differs from committed source evidence';
    END IF;

    -- Positive observed roots survive even when overall snapshot coverage remains UNKNOWN.
    INSERT INTO managed_file_snapshot_blob_roots
        SELECT s.fingerprint,blob_tenant_scope,content_sha256,content_bytes
        FROM managed_file_write_blob_roots WHERE fingerprint=s.fingerprint
        ON CONFLICT DO NOTHING;
    IF NEW.write_mode='INSERT' AND s.inherited_membership IS NOT NULL THEN
        INSERT INTO managed_file_snapshot_blob_roots
            SELECT s.fingerprint,r.blob_tenant_scope,r.content_sha256,r.content_bytes
            FROM managed_file_snapshot_blob_roots r JOIN managed_source_publications parent
                ON parent.fingerprint=r.fingerprint
            WHERE parent.fingerprint=s.inherited_membership AND parent.state='ACCEPTED'
              AND parent.catalog_name=s.catalog_name AND parent.catalog_incarnation=s.catalog_incarnation
              AND parent.tenant_id=s.tenant_id AND parent.table_id=s.table_id AND parent.generation=s.generation
              AND parent.dataset_uri=s.dataset_uri AND parent.published_version=s.base_version
            ON CONFLICT DO NOTHING;
    END IF;

    SELECT * INTO verified FROM managed_file_complete_write_inventories WHERE fingerprint=s.fingerprint;
    IF FOUND AND NEW.write_mode='INSERT' THEN
        IF s.base_version=0 AND s.inherited_membership IS NULL THEN
            complete := s.row_count=verified.inspected_rows;
        ELSIF s.base_version>0 AND s.inherited_membership IS NOT NULL THEN
            SELECT p.row_count INTO parent_rows FROM managed_source_publications p
                JOIN managed_file_complete_snapshots c ON c.fingerprint=p.fingerprint
                WHERE p.fingerprint=s.inherited_membership AND p.state='ACCEPTED'
                  AND p.catalog_name=s.catalog_name AND p.catalog_incarnation=s.catalog_incarnation
                  AND p.tenant_id=s.tenant_id AND p.table_id=s.table_id AND p.generation=s.generation
                  AND p.dataset_uri=s.dataset_uri AND p.published_version=s.base_version;
            IF FOUND THEN complete := s.row_count-parent_rows=verified.inspected_rows; END IF;
        END IF;
    END IF;
    -- Overwrites, row transitions and conflicting content identities remain UNKNOWN.
    IF complete AND NOT EXISTS (
        SELECT 1 FROM managed_file_snapshot_blob_roots WHERE fingerprint=s.fingerprint
        GROUP BY blob_tenant_scope,content_sha256 HAVING count(DISTINCT content_bytes)>1
    ) THEN
        INSERT INTO managed_file_complete_snapshots(fingerprint,write_inventory_sha256,parent_fingerprint)
            VALUES (s.fingerprint,verified.inventory_sha256,s.inherited_membership);
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_file_committed_snapshot AFTER UPDATE OF state ON write_commit_journal
    FOR EACH ROW EXECUTE FUNCTION retain_managed_file_committed_snapshot();

CREATE VIEW managed_file_snapshot_coverage AS
    SELECT a.fingerprint,CASE WHEN c.fingerprint IS NULL THEN 'UNKNOWN' ELSE 'COMPLETE' END AS coverage
    FROM managed_file_snapshot_admissions a LEFT JOIN managed_file_complete_snapshots c USING(fingerprint);
CREATE VIEW managed_file_write_coverage AS
    SELECT a.fingerprint,CASE WHEN v.fingerprint IS NULL THEN 'UNKNOWN' ELSE 'COMPLETE' END AS coverage
    FROM managed_file_write_admissions a LEFT JOIN managed_file_complete_write_inventories v USING(fingerprint);

-- A root with no backend identity conservatively protects the content on every backend.
-- Stage retains its own exact physical-table/control identity and original backend evidence.
CREATE VIEW managed_file_reference_roots AS
    SELECT 'WRITE'::TEXT AS root_kind,r.fingerprint AS root_id,a.tenant_id,
           NULL::TEXT AS table_id,NULL::BIGINT AS snapshot_version,NULL::TEXT AS snapshot_manifest_sha256,
           r.blob_tenant_scope,r.content_sha256,r.content_bytes,NULL::TEXT AS backend_sha256
        FROM managed_file_write_blob_roots r JOIN managed_file_write_admissions a USING(fingerprint)
    UNION ALL
    SELECT 'MANAGED_SNAPSHOT',r.fingerprint,p.tenant_id,p.table_id,p.published_version,
           encode(p.manifest_sha256,'hex'),r.blob_tenant_scope,r.content_sha256,r.content_bytes,NULL::TEXT
        FROM managed_file_snapshot_blob_roots r JOIN managed_source_publications p USING(fingerprint)
    UNION ALL
    SELECT 'STAGE_SNAPSHOT',r.import_id::TEXT,r.tenant_id,r.table_id,r.snapshot_version,
           m.snapshot_manifest_sha256::TEXT,r.blob_tenant_scope::TEXT,r.content_sha256::TEXT,
           r.content_bytes,r.backend_sha256::TEXT
        FROM stage_import_snapshot_blob_roots r JOIN stage_import_manifests m USING(import_id)
    UNION ALL
    SELECT 'STAGE_COPY',import_id::TEXT,tenant_id,NULL::TEXT,NULL::BIGINT,NULL::TEXT,
           blob_tenant_scope::TEXT,content_sha256::TEXT,content_bytes,backend_sha256::TEXT
        FROM stage_import_copy_receipts;

-- No release/deletion API in this cohort. Old purged journals and unobserved connectors
-- cannot be enumerated; their global UNKNOWN fence is permanent until a separately qualified migration.
CREATE FUNCTION reject_managed_file_evidence_mutation() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Managed FILE reachability evidence is immutable in this cohort';
END;
$$;
DO $$
DECLARE evidence_table TEXT;
BEGIN
    FOREACH evidence_table IN ARRAY ARRAY[
        'managed_file_reachability_policy','managed_file_write_admissions','managed_file_verified_write_inventories',
        'managed_file_verified_attempts','managed_file_write_blob_roots','managed_file_snapshot_admissions',
        'managed_file_snapshot_blob_roots','managed_file_complete_snapshots'
    ] LOOP
        EXECUTE format('CREATE TRIGGER protect_managed_file_evidence BEFORE UPDATE OR DELETE ON %I '
            || 'FOR EACH ROW EXECUTE FUNCTION reject_managed_file_evidence_mutation()',evidence_table);
        EXECUTE format('CREATE TRIGGER protect_managed_file_truncate BEFORE TRUNCATE ON %I '
            || 'FOR EACH STATEMENT EXECUTE FUNCTION reject_managed_file_evidence_mutation()',evidence_table);
    END LOOP;
END;
$$;
