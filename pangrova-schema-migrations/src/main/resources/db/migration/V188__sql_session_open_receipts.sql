-- An idempotent open is part of immutable SQL session identity, not an authentication credential.
-- NULL preserves every original V184/private unkeyed creation; no old receipt is invented.
ALTER TABLE sql_sessions
    ADD COLUMN open_key_sha256 TEXT CHECK (open_key_sha256 ~ '^[0-9a-f]{64}$'),
    ADD COLUMN open_lifetime_ms BIGINT CHECK (open_lifetime_ms BETWEEN 1000 AND 86400000),
    ADD CONSTRAINT sql_session_open_receipt_complete CHECK (
        (open_key_sha256 IS NULL AND open_lifetime_ms IS NULL)
        OR (open_key_sha256 IS NOT NULL AND open_lifetime_ms IS NOT NULL
            AND expires_at = opened_at + (open_lifetime_ms * interval '1 millisecond')));

-- Owner IDs may each be 2048 UTF-8 bytes: index a fixed-width, framed SHA-256 scope,
-- not an oversized text tuple. Replay also compares the complete owner and key bytes.
CREATE FUNCTION sql_session_open_scope(tenant TEXT, principal TEXT, key_digest TEXT)
RETURNS TEXT LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SET search_path = pg_catalog AS $$
    SELECT encode(sha256(
        convert_to('pangrova-sql-session-open-v1', 'UTF8')
        || int4send(octet_length(convert_to(tenant, 'UTF8'))) || convert_to(tenant, 'UTF8')
        || int4send(octet_length(convert_to(principal, 'UTF8'))) || convert_to(principal, 'UTF8')
        || decode(key_digest, 'hex')), 'hex')
$$;
CREATE UNIQUE INDEX sql_session_open_scope_unique
    ON sql_sessions (sql_session_open_scope(tenant_id, principal, open_key_sha256))
    WHERE open_key_sha256 IS NOT NULL;

CREATE OR REPLACE FUNCTION guard_sql_session_head() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'SQL session identity cannot be reissued';
    END IF;
    IF ROW(NEW.session_id, NEW.tenant_id, NEW.principal, NEW.opened_at, NEW.expires_at,
               NEW.open_key_sha256, NEW.open_lifetime_ms)
        IS DISTINCT FROM ROW(OLD.session_id, OLD.tenant_id, OLD.principal, OLD.opened_at, OLD.expires_at,
                                 OLD.open_key_sha256, OLD.open_lifetime_ms)
        OR OLD.closed_at IS NOT NULL THEN
        RAISE EXCEPTION 'SQL session identity or terminal state cannot change';
    END IF;
    IF NEW.current_revision = OLD.current_revision AND NEW.closed_at IS NOT NULL THEN
        RETURN NEW;
    END IF;
    IF NEW.current_revision <> OLD.current_revision + 1 OR NEW.closed_at IS NOT NULL
        OR OLD.expires_at <= clock_timestamp()
        OR NOT EXISTS (SELECT 1 FROM sql_session_revisions
            WHERE session_id = NEW.session_id AND revision = NEW.current_revision) THEN
        RAISE EXCEPTION 'SQL session head requires an exact new revision';
    END IF;
    RETURN NEW;
END;
$$;
