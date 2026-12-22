-- The logical contributor records one anchor, even when the sealed SDK BTree
-- spans three directories. A new filename in an old directory must not evade
-- the original-owner check just because its full object key is unallocated.
CREATE FUNCTION lance_maintenance_btree_source_matches(
    original TEXT, anchor TEXT, member_digest TEXT, successor TEXT)
RETURNS BOOLEAN LANGUAGE plpgsql STABLE STRICT AS $$
DECLARE
    root_uri TEXT;
    scope_id TEXT;
    entry RECORD;
    segment_id TEXT;
    segments TEXT[]:=ARRAY[]::TEXT[];
    files INTEGER:=0;
    total BIGINT:=0;
    field_value TEXT;
    encoded BYTEA;
    payload BYTEA:=''::BYTEA;
BEGIN
    SELECT p.dataset_uri,p.exact_revision_scope_sha256 INTO root_uri,scope_id
    FROM managed_source_publications p JOIN managed_source_exact_closure_seals s USING(fingerprint)
    WHERE p.fingerprint=original AND p.state='ACCEPTED' AND p.dataset_uri LIKE 's3://%';
    IF NOT FOUND OR scope_id IS NULL THEN RETURN false; END IF;

    -- CatalogObjectMembership v1: UTF-8 fields with big-endian lengths,
    -- followed for each exact member by its extent and raw content digest.
    FOREACH field_value IN ARRAY ARRAY['pangrova-catalog-object-members-v1',scope_id,root_uri] LOOP
        encoded:=convert_to(field_value,'UTF8');
        payload:=payload||int4send(octet_length(encoded))||encoded;
    END LOOP;
    FOR entry IN
        SELECT m.relative_path,r.provider,r.scope_sha256,r.version_id,r.size_bytes,r.content_sha256
        FROM managed_source_exact_closure_members m
        JOIN managed_source_exact_closure_receipts r
            ON r.fingerprint=m.receipt_fingerprint AND r.relative_path=m.relative_path
        WHERE m.fingerprint=original AND starts_with(m.relative_path,'_indices/')
        ORDER BY m.relative_path COLLATE "C" LIMIT 65
    LOOP
        files:=files+1;
        IF files>64 OR entry.provider<>'S3' OR entry.scope_sha256<>scope_id
            OR entry.size_bytes NOT BETWEEN 1 AND 67108864-total
            OR entry.relative_path COLLATE "C" !~ '^_indices/[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}/[A-Za-z0-9_.=-]+[.]lance$'
        THEN RETURN false; END IF;
        total:=total+entry.size_bytes;
        segment_id:=split_part(entry.relative_path,'/',2);
        IF segment_id='00000000-0000-0000-0000-000000000000' OR segment_id=successor THEN
            RETURN false;
        END IF;
        IF NOT (segment_id=ANY(segments)) THEN segments:=array_append(segments,segment_id); END IF;
        FOREACH field_value IN ARRAY ARRAY[root_uri||'/'||entry.relative_path,entry.version_id] LOOP
            encoded:=convert_to(field_value,'UTF8');
            payload:=payload||int4send(octet_length(encoded))||encoded;
        END LOOP;
        payload:=payload||int8send(entry.size_bytes)||decode(entry.content_sha256,'hex');
    END LOOP;
    RETURN cardinality(segments) IN (1,3) AND segments[1]=anchor AND encode(sha256(payload),'hex')=member_digest;
END $$;

-- The preceding roster_insert trigger holds the live publication, sealed base,
-- original invocation and matching producer/observer under the existing fence.
CREATE FUNCTION guard_lance_maintenance_btree_source() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    original TEXT;
    recorded JSONB;
BEGIN
    SELECT p.inherited_membership,r.details->'_worker_result'->'lance_roles'->'producer'->'indexedContributor'
        INTO STRICT original,recorded
    FROM managed_source_publications p JOIN table_control_maintenance_run r ON r.run_id=p.execution_id::uuid
    WHERE p.fingerprint=NEW.maintenance_publication_fingerprint;
    IF lance_maintenance_btree_source_matches(original,recorded->>'segment',recorded->>'membershipSha256',
            NEW.lance_maintenance_index_roster->>'successor') IS NOT TRUE THEN
        RAISE EXCEPTION 'Indexed final output requires a fresh directory and the full original BTree';
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER lance_maintenance_index_roster_source BEFORE INSERT ON iceberg_object_owners
    FOR EACH ROW WHEN (NEW.lance_maintenance_index_roster IS NOT NULL)
    EXECUTE FUNCTION guard_lance_maintenance_btree_source();
