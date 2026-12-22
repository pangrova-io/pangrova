-- V358 authorizes a sealed BTree roster per slot. Enforce that same inventory
-- at the statement boundary and again against the exact accepted revisions.
CREATE OR REPLACE FUNCTION require_maintenance_publication_inventory() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    original RECORD;
    reserved RECORD;
BEGIN
    FOR original IN
        SELECT o.fingerprint, o.lance_maintenance_index_roster AS roster,
               (r.details->>'compaction_working_bytes')::numeric AS byte_limit,
               (r.details#>>'{_worker_result,lance_roles,producer,indexedSpillBytes}')::bigint AS spill_limit
        FROM (SELECT DISTINCT fingerprint FROM inserted_final_slots) s
        JOIN iceberg_object_owners o USING(fingerprint)
        JOIN managed_source_publications p ON p.fingerprint=o.maintenance_publication_fingerprint
        JOIN table_control_maintenance_run r ON r.run_id=p.execution_id::uuid
        FOR UPDATE OF o
    LOOP
        -- The row guard permits exactly the two metadata paths and the frozen
        -- (URI, length, digest) triples. Unique paths and cardinality prove coverage.
        SELECT count(*) AS files, count(DISTINCT uri) AS paths, sum(bytes) AS bytes,
               COALESCE(sum(bytes) FILTER (WHERE lance_maintenance_index_contains_slot(
                   original.roster,uri,bytes,sha256)),0) AS index_bytes
        INTO reserved FROM write_commit_reserved_objects WHERE fingerprint=original.fingerprint;
        IF reserved.files<>2+COALESCE(jsonb_array_length(original.roster->'members'),0)
            OR reserved.paths<>reserved.files OR original.byte_limit IS NULL
            OR reserved.bytes>original.byte_limit OR reserved.bytes-reserved.index_bytes>16777216
            OR (original.roster IS NOT NULL AND (original.spill_limit IS NULL
                OR original.spill_limit NOT BETWEEN 1 AND 67108864 OR reserved.index_bytes>original.spill_limit))
        THEN RAISE EXCEPTION 'Final maintenance inventory differs from the original roster or byte grants';
        END IF;
    END LOOP;
    RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION require_verified_maintenance_publication_outputs() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    expected BIGINT;
    verified RECORD;
BEGIN
    IF NEW.state<>'ACCEPTED' OR OLD.state='ACCEPTED' THEN RETURN NEW; END IF;
    SELECT 2+COALESCE(jsonb_array_length(o.lance_maintenance_index_roster->'members'),0)
        INTO expected FROM iceberg_object_owners o
        WHERE o.maintenance_publication_fingerprint=NEW.fingerprint;
    IF NOT FOUND THEN RETURN NEW; END IF;

    SELECT count(*) AS files, count(DISTINCT s.uri) AS paths,
           count(*) FILTER (WHERE m.relative_path=NEW.manifest_relative_path
               AND NEW.manifest_sha256=s.sha256 AND NEW.manifest_size=s.bytes) AS manifests
    INTO verified FROM write_commit_reserved_objects s
    LEFT JOIN managed_source_exact_closure_receipts m ON m.fingerprint=s.fingerprint
        AND s.uri=NEW.dataset_uri||'/'||m.relative_path
        AND (m.provider,m.scope_sha256,m.object_key,m.version_id,m.size_bytes,m.content_sha256)
            =(s.provider,s.storage_scope,s.object_key,s.object_version,s.bytes,encode(s.sha256,'hex'))
    -- The transaction is catalog metadata with its own verified slot. It is
    -- deliberately outside the SDK read closure (manifest, data and index).
    WHERE s.fingerprint=NEW.fingerprint AND s.state='VERIFIED'
        AND (m.fingerprint IS NOT NULL OR EXISTS (
            SELECT 1 FROM managed_source_objects t
            WHERE t.fingerprint=s.fingerprint AND t.size_bytes=s.bytes
                AND t.relative_path='_transactions/'||NEW.base_version::text||'-'||NEW.execution_id||'.txn'
                AND s.uri=NEW.dataset_uri||'/'||t.relative_path));
    IF verified.files<>expected OR verified.paths<>expected OR verified.manifests<>1 THEN
        RAISE EXCEPTION 'Maintenance acceptance requires every exact verified original output revision';
    END IF;
    RETURN NEW;
END $$;
