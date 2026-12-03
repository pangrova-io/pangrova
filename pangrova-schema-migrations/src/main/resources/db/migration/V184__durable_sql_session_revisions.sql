-- A SQL client session is not an authentication session. Reads and SET use an exact client-scoped revision.
CREATE TABLE sql_sessions (
    session_id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL CHECK (octet_length(tenant_id) BETWEEN 1 AND 2048),
    principal TEXT NOT NULL CHECK (octet_length(principal) BETWEEN 1 AND 2048),
    current_revision BIGINT NOT NULL CHECK (current_revision BETWEEN 0 AND 4096),
    opened_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL CHECK (expires_at > opened_at),
    closed_at TIMESTAMPTZ CHECK (closed_at >= opened_at)
);
CREATE TABLE sql_session_revisions (
    session_id UUID NOT NULL REFERENCES sql_sessions(session_id),
    revision BIGINT NOT NULL CHECK (revision BETWEEN 0 AND 4096),
    properties JSONB NOT NULL CHECK (
        jsonb_typeof(properties) = 'object'
        AND properties - ARRAY['catalog','schema','timezone','locale'] = '{}'::jsonb
        AND (NOT (properties ? 'catalog') OR jsonb_typeof(properties->'catalog') = 'string')
        AND (NOT (properties ? 'schema') OR jsonb_typeof(properties->'schema') = 'string')
        AND (NOT (properties ? 'timezone') OR jsonb_typeof(properties->'timezone') = 'string')
        AND (NOT (properties ? 'locale') OR jsonb_typeof(properties->'locale') = 'string')
        AND octet_length(properties::text) <= 8192),
    operation_id TEXT CHECK (octet_length(operation_id) BETWEEN 1 AND 2048),
    property_name TEXT CHECK (property_name IN ('catalog','schema','timezone','locale')),
    property_value TEXT CHECK (octet_length(property_value) BETWEEN 1 AND 1024),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (session_id, revision),
    UNIQUE (session_id, operation_id),
    CHECK ((revision = 0 AND operation_id IS NULL AND property_name IS NULL AND property_value IS NULL)
        OR (revision > 0 AND operation_id IS NOT NULL AND property_name IS NOT NULL AND property_value IS NOT NULL))
);
ALTER TABLE sql_sessions ADD CONSTRAINT sql_session_head_revision
    FOREIGN KEY (session_id, current_revision) REFERENCES sql_session_revisions(session_id, revision)
    DEFERRABLE INITIALLY DEFERRED;

CREATE FUNCTION guard_sql_session_revision() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    head sql_sessions%ROWTYPE;
    prior JSONB;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'SQL session revision receipts are immutable';
    END IF;
    SELECT * INTO STRICT head FROM sql_sessions WHERE session_id = NEW.session_id FOR UPDATE;
    IF head.closed_at IS NOT NULL OR head.expires_at <= clock_timestamp() THEN
        RAISE EXCEPTION 'SQL session is terminal';
    END IF;
    IF NEW.revision = 0 AND head.current_revision = 0 THEN
        RETURN NEW;
    END IF;
    SELECT properties INTO STRICT prior FROM sql_session_revisions
        WHERE session_id = NEW.session_id AND revision = head.current_revision;
    IF NEW.revision <> head.current_revision + 1
        OR NEW.properties IS DISTINCT FROM prior || jsonb_build_object(NEW.property_name, NEW.property_value) THEN
        RAISE EXCEPTION 'SQL session revision must append one exact assignment';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER sql_session_revision_transition BEFORE INSERT OR UPDATE OR DELETE ON sql_session_revisions
    FOR EACH ROW EXECUTE FUNCTION guard_sql_session_revision();

CREATE FUNCTION guard_sql_session_head() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'SQL session identity cannot be reissued';
    END IF;
    IF ROW(NEW.session_id, NEW.tenant_id, NEW.principal, NEW.opened_at, NEW.expires_at)
        IS DISTINCT FROM ROW(OLD.session_id, OLD.tenant_id, OLD.principal, OLD.opened_at, OLD.expires_at)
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
CREATE TRIGGER sql_session_head_transition BEFORE UPDATE OR DELETE ON sql_sessions
    FOR EACH ROW EXECUTE FUNCTION guard_sql_session_head();
