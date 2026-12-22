-- DROP closes admission. It must also make the active Native publication
-- discoverable by the exact retirement sweep, without releasing any reader.
ALTER TABLE index_generation_manifests DROP CONSTRAINT chk_index_retirement_evidence;
ALTER TABLE index_generation_manifests ADD CONSTRAINT chk_index_retirement_evidence CHECK (
    (state='ACTIVE' AND retired_at IS NULL AND retirement_reason IS NULL)
    OR (state='RETIRED' AND retired_at IS NOT NULL
        AND retirement_reason IS NOT NULL
        AND retirement_reason IN ('source_snapshot_drift','superseded','legacy_retired','index_dropped'))
);

CREATE FUNCTION retire_dropped_native_index() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE index_generation_manifests
       SET state='RETIRED',
           retired_at=GREATEST(published_at, NEW.updated_at, statement_timestamp()),
           retirement_reason='index_dropped'
     WHERE index_id=NEW.index_id AND state='ACTIVE'
       AND artifact_type IN ('TEXT_INDEX','VECTOR_INDEX');
    RETURN NEW;
END;
$$;

CREATE TRIGGER retire_dropped_native_index AFTER UPDATE OF state ON index_descriptors
    FOR EACH ROW WHEN (OLD.state IS DISTINCT FROM 'DROPPED' AND NEW.state='DROPPED')
    EXECUTE FUNCTION retire_dropped_native_index();
