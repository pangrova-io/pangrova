-- This is current installed Java Stage capability, independent of the Native inventory.
-- A registration without that host has no capability. Nothing is inferred from a TLS port.
ALTER TABLE worker_registry
    ADD COLUMN stage_preparation_mode VARCHAR(32),
    ADD COLUMN stage_preparation_backend_sha256 VARCHAR(64),
    ADD CONSTRAINT worker_registry_stage_preparation_identity_check CHECK (
        (stage_preparation_mode IS NULL AND stage_preparation_backend_sha256 IS NULL)
        OR (stage_preparation_mode IS NOT NULL
            AND stage_preparation_backend_sha256 IS NOT NULL
            AND stage_preparation_mode IN ('GOVERNED_CONTENT', 'EXACT_VERSIONED')
            AND stage_preparation_backend_sha256 ~ '^[0-9a-f]{64}$'
            AND admission_domain_id IS NOT NULL
            AND incarnation_id IS NOT NULL
            AND copy_task_tls_port > 0)
    );

-- A current process has one immutable installed Stage host. The same logical worker ID
-- may register a new execution incarnation, but heartbeat/refresh cannot change this authority.
CREATE FUNCTION require_immutable_worker_stage_preparation() RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF OLD.admission_domain_id IS NOT DISTINCT FROM NEW.admission_domain_id
        AND OLD.incarnation_id IS NOT DISTINCT FROM NEW.incarnation_id
        AND (OLD.stage_preparation_mode IS DISTINCT FROM NEW.stage_preparation_mode
            OR OLD.stage_preparation_backend_sha256 IS DISTINCT FROM NEW.stage_preparation_backend_sha256)
    THEN
        RAISE EXCEPTION 'Worker Stage preparation capability is immutable within one incarnation'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER worker_registry_immutable_stage_preparation
BEFORE UPDATE OF admission_domain_id, incarnation_id, stage_preparation_mode, stage_preparation_backend_sha256
ON worker_registry
FOR EACH ROW EXECUTE FUNCTION require_immutable_worker_stage_preparation();
