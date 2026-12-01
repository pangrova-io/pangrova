-- This private cohort must be enrolled before the first SDK issuance. Existing
-- accepted/unscoped publications have no exact closure evidence and stay that way.
CREATE TABLE managed_source_exact_closure_intents (
    fingerprint TEXT PRIMARY KEY REFERENCES managed_source_publications(fingerprint),
    scope_sha256 TEXT NOT NULL CHECK(scope_sha256 ~ '^[0-9a-f]{64}$'),
    base_membership TEXT REFERENCES managed_source_exact_closure_intents(fingerprint),
    protocol SMALLINT NOT NULL CHECK(protocol=1)
);

-- Only newly registered physical SOURCE objects receive a new receipt. A later
-- closure can reference an already accepted receipt, never reinterpret its bytes.
CREATE TABLE managed_source_exact_closure_receipts (
    fingerprint TEXT NOT NULL REFERENCES managed_source_exact_closure_intents(fingerprint),
    relative_path TEXT NOT NULL,
    provider TEXT NOT NULL CHECK(provider IN ('S3','OSS')),
    scope_sha256 TEXT NOT NULL CHECK(scope_sha256 ~ '^[0-9a-f]{64}$'),
    object_key TEXT NOT NULL CHECK(octet_length(object_key) BETWEEN 1 AND 1024),
    version_id TEXT NOT NULL CHECK(octet_length(version_id) BETWEEN 1 AND 1024
        AND version_id<>'null' AND version_id !~ '[[:cntrl:] ]'),
    size_bytes BIGINT NOT NULL CHECK(size_bytes>=0),
    content_sha256 TEXT NOT NULL CHECK(content_sha256 ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY(fingerprint,relative_path),
    FOREIGN KEY(fingerprint,relative_path) REFERENCES managed_source_objects(fingerprint,relative_path)
);

CREATE TABLE managed_source_exact_closure_members (
    fingerprint TEXT NOT NULL REFERENCES managed_source_exact_closure_intents(fingerprint),
    relative_path TEXT NOT NULL,
    receipt_fingerprint TEXT NOT NULL,
    PRIMARY KEY(fingerprint,relative_path),
    FOREIGN KEY(receipt_fingerprint,relative_path)
        REFERENCES managed_source_exact_closure_receipts(fingerprint,relative_path),
    CHECK(NOT starts_with(relative_path,'_pangrova/prepared/')
        AND NOT starts_with(relative_path,'_transactions/') AND NOT starts_with(relative_path,'_versions/'))
);

CREATE TABLE managed_source_exact_closure_seals (
    fingerprint TEXT PRIMARY KEY REFERENCES managed_source_exact_closure_intents(fingerprint),
    manifest_relative_path TEXT NOT NULL,
    FOREIGN KEY(fingerprint,manifest_relative_path)
        REFERENCES managed_source_exact_closure_receipts(fingerprint,relative_path),
    data_count BIGINT NOT NULL CHECK(data_count BETWEEN 0 AND 2097152),
    data_sha256 TEXT NOT NULL CHECK(data_sha256 ~ '^[0-9a-f]{64}$'),
    invocation_id TEXT NOT NULL UNIQUE REFERENCES managed_source_prepare_invocations(invocation_id),
    response_sha256 BYTEA NOT NULL CHECK(octet_length(response_sha256)=32)
);

CREATE FUNCTION require_managed_source_exact_closure_intent() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    IF NOT FOUND OR p.state<>'PREPARING' OR
        p.exact_revision_scope_sha256 IS DISTINCT FROM NEW.scope_sha256 OR
        p.inherited_membership IS DISTINCT FROM NEW.base_membership
        OR EXISTS (SELECT 1 FROM managed_source_prepare_invocations i WHERE i.fingerprint=p.fingerprint)
        OR EXISTS (SELECT 1 FROM managed_source_objects o WHERE o.fingerprint=p.fingerprint)
        OR (p.base_version=0) IS DISTINCT FROM (NEW.base_membership IS NULL) THEN
        RAISE EXCEPTION 'Exact closure requires the original pre-issuance candidate';
    END IF;
    IF NEW.base_membership IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM managed_source_publications b
        JOIN managed_source_exact_closure_intents bi USING(fingerprint)
        JOIN managed_source_exact_closure_seals bs USING(fingerprint)
        WHERE b.fingerprint=NEW.base_membership AND b.state='ACCEPTED'
            AND b.catalog_name=p.catalog_name AND b.catalog_incarnation=p.catalog_incarnation
            AND b.tenant_id=p.tenant_id AND b.table_id=p.table_id AND b.generation=p.generation
            AND b.dataset_uri=p.dataset_uri AND b.published_version=p.base_version
            AND bi.scope_sha256=NEW.scope_sha256
    ) THEN RAISE EXCEPTION 'Exact closure requires original accepted base evidence'; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_source_exact_closure_intent_before_issuance BEFORE INSERT
    ON managed_source_exact_closure_intents FOR EACH ROW EXECUTE FUNCTION require_managed_source_exact_closure_intent();

CREATE FUNCTION require_open_managed_source_exact_closure(candidate TEXT) RETURNS managed_source_publications
    LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=candidate FOR UPDATE;
    IF NOT FOUND OR p.state<>'PREPARED'
        OR NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_intents i WHERE i.fingerprint=candidate)
        OR EXISTS (SELECT 1 FROM managed_source_exact_closure_seals s WHERE s.fingerprint=candidate) THEN
        RAISE EXCEPTION 'Exact closure writes require an enrolled unaccepted prepared candidate';
    END IF;
    RETURN p;
END;
$$;

CREATE FUNCTION require_managed_source_exact_closure_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    p := require_open_managed_source_exact_closure(NEW.fingerprint);
    -- Existing managed-source scoped authority is S3 only (V181). The shared
    -- typed receipt also represents OSS; its route is not enabled here.
    IF NEW.provider<>upper(split_part(p.dataset_uri,'://',1)) OR NEW.scope_sha256 IS DISTINCT FROM p.exact_revision_scope_sha256
        OR NEW.object_key<>regexp_replace(p.dataset_uri,'^[a-z0-9]+://[^/]+/','')||'/'||NEW.relative_path
        OR NOT EXISTS (SELECT 1 FROM managed_source_objects o WHERE o.fingerprint=p.fingerprint
            AND o.relative_path=NEW.relative_path AND o.purpose='SOURCE' AND o.size_bytes=NEW.size_bytes
            AND o.cleanup_id IS NULL AND o.deleted_at IS NULL) THEN
        RAISE EXCEPTION 'Exact receipt requires its originally registered physical SOURCE object';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_source_exact_closure_receipt_owner BEFORE INSERT
    ON managed_source_exact_closure_receipts FOR EACH ROW EXECUTE FUNCTION require_managed_source_exact_closure_receipt();

CREATE FUNCTION require_managed_source_exact_closure_member() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    p := require_open_managed_source_exact_closure(NEW.fingerprint);
    IF NEW.receipt_fingerprint<>p.fingerprint AND NOT EXISTS (
        SELECT 1 FROM managed_source_exact_closure_intents i
        JOIN managed_source_exact_closure_members m ON m.fingerprint=i.base_membership
        WHERE i.fingerprint=p.fingerprint AND m.relative_path=NEW.relative_path
            AND m.receipt_fingerprint=NEW.receipt_fingerprint
    ) THEN RAISE EXCEPTION 'Inherited dependency lacks its original accepted receipt'; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_source_exact_closure_member_owner BEFORE INSERT
    ON managed_source_exact_closure_members FOR EACH ROW EXECUTE FUNCTION require_managed_source_exact_closure_member();

CREATE FUNCTION require_managed_source_exact_closure_seal() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    p := require_open_managed_source_exact_closure(NEW.fingerprint);
    IF NEW.manifest_relative_path<>p.manifest_relative_path
        OR NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts r WHERE r.fingerprint=p.fingerprint
            AND r.relative_path=p.manifest_relative_path AND r.size_bytes=p.manifest_size
            AND r.content_sha256=encode(p.manifest_sha256,'hex'))
        OR NEW.data_count<>(SELECT count(*) FROM managed_source_exact_closure_members m
            WHERE m.fingerprint=p.fingerprint)
        OR (p.row_count>0 AND NEW.data_count=0)
        OR EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts r
            WHERE r.fingerprint=p.fingerprint AND r.relative_path<>p.manifest_relative_path
                AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members m
                    WHERE m.fingerprint=p.fingerprint AND m.relative_path=r.relative_path
                        AND m.receipt_fingerprint=r.fingerprint))
        OR NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations i WHERE i.invocation_id=NEW.invocation_id
            AND i.fingerprint=p.fingerprint AND i.execution_id=p.execution_id AND i.state='DRAINED'
            AND i.response_sha256=NEW.response_sha256)
        OR EXISTS (SELECT 1 FROM managed_source_prepare_invocations i WHERE i.fingerprint=p.fingerprint
            AND i.state<>'DRAINED') THEN
        RAISE EXCEPTION 'Exact closure seal requires complete retained membership and original joined ACK';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_source_exact_closure_seal_original_ack BEFORE INSERT
    ON managed_source_exact_closure_seals FOR EACH ROW EXECUTE FUNCTION require_managed_source_exact_closure_seal();

-- Only the explicitly enrolled new cohort is blocked until positive proof. Old
-- accepted histories and existing publication routes are left unchanged.
CREATE FUNCTION require_managed_source_exact_closure_before_accept() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_intents i WHERE i.fingerprint=OLD.fingerprint)
        THEN RETURN NEW; END IF;
    IF OLD.state='ACCEPTED' AND NEW IS DISTINCT FROM OLD THEN
        RAISE EXCEPTION 'Original accepted exact source identity is immutable';
    END IF;
    IF EXISTS (SELECT 1 FROM managed_source_exact_closure_seals s WHERE s.fingerprint=OLD.fingerprint)
        AND (to_jsonb(NEW)-'state'-'payload') IS DISTINCT FROM (to_jsonb(OLD)-'state'-'payload') THEN
        RAISE EXCEPTION 'Sealed source closure identity cannot change';
    END IF;
    IF NEW.state='ACCEPTED' AND OLD.state<>'ACCEPTED'
        AND (OLD.state<>'PREPARED' OR
             NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_seals s WHERE s.fingerprint=NEW.fingerprint)
             OR EXISTS (SELECT 1 FROM managed_source_prepare_invocations i WHERE i.fingerprint=NEW.fingerprint
                 AND i.state<>'DRAINED')) THEN
        RAISE EXCEPTION 'Enrolled source cannot be accepted without complete original exact closure evidence';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_source_exact_closure_before_accept BEFORE UPDATE
    ON managed_source_publications FOR EACH ROW EXECUTE FUNCTION require_managed_source_exact_closure_before_accept();

CREATE FUNCTION require_unsealed_managed_source_exact_issuance() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- Serialize with the same immutable candidate row as enrollment/sealing.
    PERFORM 1 FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    IF EXISTS (SELECT 1 FROM managed_source_exact_closure_seals s WHERE s.fingerprint=NEW.fingerprint)
        THEN RAISE EXCEPTION 'Sealed exact source cannot issue new preparation'; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_source_exact_closure_issuance BEFORE INSERT
    ON managed_source_prepare_invocations FOR EACH ROW EXECUTE FUNCTION require_unsealed_managed_source_exact_issuance();

CREATE FUNCTION retain_managed_source_exact_closure_ack() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM managed_source_exact_closure_intents i WHERE i.fingerprint=OLD.fingerprint)
        AND ((OLD.state='DRAINED' AND NEW IS DISTINCT FROM OLD)
            OR (to_jsonb(NEW)-'state'-'response_sha256'-'drained_at') IS DISTINCT FROM
                (to_jsonb(OLD)-'state'-'response_sha256'-'drained_at')) THEN
        RAISE EXCEPTION 'Original exact closure ACK is immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_source_exact_closure_ack BEFORE UPDATE
    ON managed_source_prepare_invocations FOR EACH ROW EXECUTE FUNCTION retain_managed_source_exact_closure_ack();

CREATE FUNCTION retain_managed_source_exact_closure_evidence() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Original exact source closure evidence is immutable';
END;
$$;

DO $$
DECLARE relation TEXT;
BEGIN
    FOREACH relation IN ARRAY ARRAY[
        'managed_source_exact_closure_intents','managed_source_exact_closure_receipts',
        'managed_source_exact_closure_members','managed_source_exact_closure_seals']
    LOOP
        EXECUTE format('CREATE TRIGGER retain_exact_closure_evidence BEFORE UPDATE OR DELETE ON %I '
            'FOR EACH ROW EXECUTE FUNCTION retain_managed_source_exact_closure_evidence()',relation);
        EXECUTE format('CREATE TRIGGER retain_exact_closure_truncate BEFORE TRUNCATE ON %I '
            'FOR EACH STATEMENT EXECUTE FUNCTION retain_managed_source_exact_closure_evidence()',relation);
    END LOOP;
END;
$$;
