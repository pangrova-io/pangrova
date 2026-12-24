-- Bind a current derived-source witness to the existing exact snapshot read owner.
-- No historical read is upgraded into a qualified read, and no new read rows are created.
ALTER TABLE training_dataset_read_leases
    ADD COLUMN derived_subject_sha256 VARCHAR(64),
    ADD COLUMN derived_authorization_revision BIGINT,
    ADD COLUMN derived_authorization_generation BIGINT,
    ADD CONSTRAINT chk_dataset_derived_read_authority CHECK (
        (derived_subject_sha256 IS NULL AND derived_authorization_revision IS NULL
            AND derived_authorization_generation IS NULL)
        OR (read_purpose='PUBLIC' AND read_strategy='SNAPSHOT'
            AND derived_subject_sha256 IS NOT NULL AND derived_subject_sha256 ~ '^[a-f0-9]{64}$'
            AND derived_authorization_revision IS NOT NULL AND derived_authorization_revision>0
            AND derived_authorization_generation IS NOT NULL AND derived_authorization_generation>0));

-- A retained receipt can close and drain as before, but its original admission
-- witness is immutable. In particular, an old read cannot be backfilled.
CREATE FUNCTION dataset_guard_derived_read_authority() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' THEN
        IF ROW(OLD.derived_subject_sha256,OLD.derived_authorization_revision,OLD.derived_authorization_generation)
            IS DISTINCT FROM
            ROW(NEW.derived_subject_sha256,NEW.derived_authorization_revision,NEW.derived_authorization_generation) THEN
            RAISE EXCEPTION 'Derived snapshot read authority is immutable';
        END IF;
        IF OLD.derived_subject_sha256 IS NOT NULL AND (
            (to_jsonb(OLD)-ARRAY['state','updated_at','drained_at'])
                IS DISTINCT FROM (to_jsonb(NEW)-ARRAY['state','updated_at','drained_at'])
            OR (OLD.state='DRAINED' AND NEW IS DISTINCT FROM OLD)
            OR (OLD.state='CLOSING' AND NEW.state NOT IN ('CLOSING','DRAINED'))
            OR (OLD.state='ACTIVE' AND NEW.state='PREPARING')) THEN
            RAISE EXCEPTION 'Derived snapshot read identity and retirement are immutable';
        END IF;
    ELSIF NEW.derived_subject_sha256 IS NOT NULL AND (NEW.state<>'PREPARING' OR NOT EXISTS (
        SELECT 1 FROM training_dataset_lifecycle l
        JOIN training_dataset_versions v USING (tenant_id,catalog_name,schema_name,dataset_name,version)
        JOIN pangrova_authorization_revision a ON a.singleton
        WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND l.state='PUBLISHED' AND l.pin_state='PINNED'
            AND l.snapshot_manifest_sha256=NEW.manifest_sha256
            AND v.definition_json ? 'external_media_derivation'
            AND l.derived_media_authority_subject_sha256=NEW.derived_subject_sha256
            AND l.derived_media_authority_revision=NEW.derived_authorization_revision
            AND a.revision=NEW.derived_authorization_revision
            AND l.derived_media_authority_generation=NEW.derived_authorization_generation
            AND l.derived_media_input_checked_pages=dataset_derived_paged_count(l.tenant_id,
                v.definition_json->'external_media_derivation'->'original')
            AND l.derived_media_predecessor_checked_pages=dataset_derived_paged_count(l.tenant_id,
                v.definition_json->'external_media_derivation'->'supersedes')
            AND l.derived_media_input_checked_pages>0)) THEN
        RAISE EXCEPTION 'Derived snapshot read lacks its current original ancestry witness';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER dataset_derived_read_authority_guard
    BEFORE INSERT OR UPDATE
    ON training_dataset_read_leases FOR EACH ROW EXECUTE FUNCTION dataset_guard_derived_read_authority();
