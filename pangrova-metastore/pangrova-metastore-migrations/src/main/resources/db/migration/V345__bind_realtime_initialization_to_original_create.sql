-- One CREATE execution has one ordinary v1 and, only for its original empty
-- event table, one v2 initialization. The database determines the phase.
ALTER TABLE managed_source_publications
    ADD COLUMN realtime_initialization BOOLEAN NOT NULL DEFAULT FALSE,
    DROP CONSTRAINT managed_source_publications_execution_id_key,
    ADD CONSTRAINT managed_source_publication_phase UNIQUE (execution_id, realtime_initialization);

CREATE FUNCTION bind_realtime_initialization_phase() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' THEN
        IF (NEW.execution_id,NEW.realtime_initialization,NEW.fingerprint,NEW.inherited_membership)
           IS DISTINCT FROM (OLD.execution_id,OLD.realtime_initialization,OLD.fingerprint,OLD.inherited_membership) THEN
            RAISE EXCEPTION 'Publication identity and original execution phase are immutable';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.realtime_initialization THEN
        RAISE EXCEPTION 'Publication phase cannot be supplied by a writer';
    END IF;
    IF NEW.base_version=1 AND NEW.published_version=2 AND NEW.inherited_membership IS NOT NULL
       AND EXISTS (SELECT 1 FROM managed_source_mutation_intents i
                   WHERE i.execution_id=NEW.execution_id AND i.operation='INITIALIZE_REALTIME_EVENT') THEN
        PERFORM 1 FROM managed_source_publications b
        JOIN managed_source_mutation_intents i ON i.execution_id=b.execution_id AND i.base_membership_id=b.fingerprint
        WHERE b.execution_id=NEW.execution_id AND b.fingerprint=NEW.inherited_membership
          AND b.state='ACCEPTED' AND NOT b.realtime_initialization
          AND b.base_version=0 AND b.published_version=1 AND b.row_count=0 AND NEW.state='PREPARING'
          AND i.operation='INITIALIZE_REALTIME_EVENT' AND i.base_version=1 AND i.target_version=2
          AND i.base_revision=NEW.base_revision AND i.row_count=0
          AND i.base_schema_sha256=b.schema_sha256 AND i.target_schema_sha256=NEW.schema_sha256
          AND (b.catalog_name,b.catalog_incarnation,b.catalog_revision,b.tenant_id,b.schema_name,b.table_name,
               b.table_id,b.dataset_uri,b.generation,b.schema_sha256,b.exact_revision_scope_sha256,
               b.intent_owner_id,b.intent_owner_incarnation,b.intent_owner_token)
              =(NEW.catalog_name,NEW.catalog_incarnation,NEW.catalog_revision,NEW.tenant_id,NEW.schema_name,
                NEW.table_name,NEW.table_id,NEW.dataset_uri,NEW.generation,NEW.schema_sha256,
                NEW.exact_revision_scope_sha256,NEW.intent_owner_id,NEW.intent_owner_incarnation,NEW.intent_owner_token)
        FOR SHARE OF b,i;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'Realtime initialization requires the same execution and accepted empty v1';
        END IF;
        NEW.realtime_initialization := TRUE;
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER bind_realtime_initialization_phase
    BEFORE INSERT OR UPDATE ON managed_source_publications
    FOR EACH ROW EXECUTE FUNCTION bind_realtime_initialization_phase();
