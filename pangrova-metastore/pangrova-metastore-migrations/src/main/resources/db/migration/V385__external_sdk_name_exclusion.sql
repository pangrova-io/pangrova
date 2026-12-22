-- V161 owns per-tenant registrations. SDK table names (including rename
-- destinations) are shared by all tenants of the same catalog incarnation.
-- Serialize the two short publication steps only, never external object I/O.
CREATE FUNCTION require_disjoint_sdk_registration() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    incarnation TEXT;
    external_claim BOOLEAN := TG_TABLE_NAME = 'external_source_registrations';
    conflict_found BOOLEAN;
BEGIN
    IF external_claim THEN
        incarnation := NEW.catalog_incarnation;
    ELSE
        SELECT catalog_incarnation_id INTO incarnation FROM table_control_registry
        WHERE table_id=NEW.table_id;
    END IF;
    IF NOT EXISTS (SELECT FROM catalog_definitions WHERE name=NEW.catalog_name
            AND incarnation_id=incarnation AND provider IN ('paimon','iceberg')
            AND properties ? 'external_read_root') THEN
        RETURN NEW;
    END IF;

    -- A waiting writer needs a fresh snapshot after acquiring the lock.
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'SDK name publication requires a current registration snapshot';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(jsonb_build_array(
        'external-sdk-name',NEW.catalog_name,incarnation,NEW.schema_name,NEW.table_name)::text,0));
    IF external_claim THEN
        SELECT EXISTS (
            SELECT FROM table_control_name_reservation n JOIN table_control_registry t USING (table_id)
            WHERE n.catalog_name=NEW.catalog_name AND n.schema_name=NEW.schema_name
              AND n.table_name=NEW.table_name AND t.catalog_incarnation_id=incarnation
        ) INTO conflict_found;
    ELSE
        SELECT EXISTS (
            SELECT FROM external_source_registrations e WHERE e.catalog_name=NEW.catalog_name
              AND e.catalog_incarnation=incarnation AND e.schema_name=NEW.schema_name
              AND e.table_name=NEW.table_name
        ) INTO conflict_found;
    END IF;
    IF conflict_found THEN
        RAISE EXCEPTION 'SDK table name has a conflicting registration' USING ERRCODE='23505';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER external_registration_excludes_sdk_name
AFTER INSERT OR UPDATE ON external_source_registrations
FOR EACH ROW EXECUTE FUNCTION require_disjoint_sdk_registration();
CREATE TRIGGER sdk_name_excludes_external_registration
AFTER INSERT OR UPDATE ON table_control_name_reservation
FOR EACH ROW EXECUTE FUNCTION require_disjoint_sdk_registration();
