-- Unqualified private SQL sessions: one bounded active admission authority per tenant,
-- not a process-local counter. Existing V184/V188 rows keep their original replay contract.
ALTER TABLE sql_sessions ADD COLUMN receipt_replay_until TIMESTAMPTZ;
ALTER TABLE sql_sessions ADD CONSTRAINT sql_session_replay_horizon_exact CHECK (
    receipt_replay_until IS NULL OR receipt_replay_until = expires_at + interval '168 hours');

CREATE FUNCTION sql_session_tenant_scope(tenant TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SET search_path = pg_catalog AS $$
    SELECT encode(sha256(convert_to('pangrova-sql-session-tenant-v1', 'UTF8')
        || int4send(octet_length(convert_to(tenant, 'UTF8'))) || convert_to(tenant, 'UTF8')), 'hex')
$$;
-- A real row write serializes admissions even on repeatable-read transactions: a stale
-- snapshot must fail with a serialization error rather than exceed the active limit.
CREATE TABLE sql_session_tenant_admission (
    tenant_scope TEXT PRIMARY KEY CHECK (tenant_scope ~ '^[0-9a-f]{64}$'),
    tenant_id TEXT COLLATE "C" NOT NULL CHECK (octet_length(tenant_id) BETWEEN 1 AND 2048),
    CHECK (tenant_scope = sql_session_tenant_scope(tenant_id))
);
CREATE INDEX sql_session_active_scope_expiry
    ON sql_sessions (sql_session_tenant_scope(tenant_id), expires_at) WHERE closed_at IS NULL;

CREATE FUNCTION sql_session_receipt_replay_allowed(horizon TIMESTAMPTZ, observed_at TIMESTAMPTZ)
RETURNS BOOLEAN LANGUAGE sql IMMUTABLE PARALLEL SAFE SET search_path = pg_catalog AS $$
    SELECT horizon IS NULL OR observed_at < horizon
$$;

CREATE FUNCTION guard_sql_session_admission() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    scope TEXT := sql_session_tenant_scope(NEW.tenant_id);
    admitted TEXT;
    observed TIMESTAMPTZ;
    lifetime_millis NUMERIC;
    active_tenant BIGINT;
    active_owner BIGINT;
BEGIN
    INSERT INTO sql_session_tenant_admission(tenant_scope, tenant_id)
    VALUES (scope, NEW.tenant_id)
    ON CONFLICT (tenant_scope) DO UPDATE SET tenant_id = EXCLUDED.tenant_id
        WHERE sql_session_tenant_admission.tenant_id = EXCLUDED.tenant_id
    RETURNING tenant_id INTO admitted;
    IF admitted IS NULL THEN
        RAISE EXCEPTION 'SQL session tenant admission identity differs';
    END IF;
    -- ON CONFLICT replay must still work at capacity, even after the original session is closed.
    -- Exact properties and lifetime are checked by the repository; the unique index prevents
    -- this INSERT from creating a second head. Hash scope alone is not owner equality.
    IF NEW.open_key_sha256 IS NOT NULL AND EXISTS (
        SELECT 1 FROM sql_sessions s WHERE s.open_key_sha256 IS NOT NULL
          AND sql_session_open_scope(s.tenant_id, s.principal, s.open_key_sha256) =
              sql_session_open_scope(NEW.tenant_id, NEW.principal, NEW.open_key_sha256)
          AND s.tenant_id COLLATE "C" = NEW.tenant_id COLLATE "C"
          AND s.principal COLLATE "C" = NEW.principal COLLATE "C"
          AND s.open_key_sha256 COLLATE "C" = NEW.open_key_sha256 COLLATE "C"
    ) THEN
        NEW.receipt_replay_until := NEW.expires_at + interval '168 hours';
        RETURN NEW;
    END IF;
    observed := clock_timestamp();
    SELECT count(*), count(*) FILTER (WHERE principal COLLATE "C" = NEW.principal COLLATE "C")
      INTO active_tenant, active_owner
      FROM (SELECT principal FROM sql_sessions s
            WHERE sql_session_tenant_scope(s.tenant_id) = scope
              AND s.tenant_id COLLATE "C" = NEW.tenant_id COLLATE "C"
              AND s.closed_at IS NULL AND s.expires_at > observed
            LIMIT 128) active;
    -- The bounded scan is complete whenever the tenant is under capacity.
    IF active_tenant >= 128 OR active_owner >= 8 THEN
        RAISE EXCEPTION USING ERRCODE = 'P0S01', MESSAGE = 'SQL session active quota reached';
    END IF;
    -- A request waiting for another coordinator's admission does not consume its
    -- admitted lifetime. The database clock, after the serialized admission, is authoritative.
    lifetime_millis := extract(epoch FROM (NEW.expires_at - NEW.opened_at)) * 1000;
    IF lifetime_millis < 1000 OR lifetime_millis > 86400000
        OR lifetime_millis <> trunc(lifetime_millis) THEN
        RAISE EXCEPTION 'Invalid SQL session lifetime';
    END IF;
    NEW.opened_at := observed;
    NEW.expires_at := observed + (lifetime_millis * interval '1 millisecond');
    -- The original expiry (not an early close) fixes the immutable recovery horizon.
    NEW.receipt_replay_until := NEW.expires_at + interval '168 hours';
    RETURN NEW;
END;
$$;
CREATE TRIGGER sql_session_admission BEFORE INSERT ON sql_sessions
    FOR EACH ROW EXECUTE FUNCTION guard_sql_session_admission();

CREATE OR REPLACE FUNCTION guard_sql_session_head() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'SQL session identity cannot be reissued';
    END IF;
    IF ROW(NEW.session_id, NEW.tenant_id, NEW.principal, NEW.opened_at, NEW.expires_at,
               NEW.open_key_sha256, NEW.open_lifetime_ms, NEW.receipt_replay_until)
        IS DISTINCT FROM ROW(OLD.session_id, OLD.tenant_id, OLD.principal, OLD.opened_at, OLD.expires_at,
                                 OLD.open_key_sha256, OLD.open_lifetime_ms, OLD.receipt_replay_until)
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
