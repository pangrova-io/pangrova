-- The current format publication path has no Native proof that physical rows consumed reserved
-- logical identities. Once a table has such an epoch, the legacy writer must not publish it.
-- Both admission and activation serialize on the same exact source head. This is a safety barrier,
-- not an activation API: a future producer must also prove task/SDK drain and exact physical rows.
CREATE FUNCTION guard_managed_source_legacy_row_publication() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state='ABORTED' THEN RETURN NEW; END IF;
    IF TG_OP='UPDATE' AND OLD.state='ACCEPTED' AND NEW.state='ACCEPTED' THEN RETURN NEW; END IF;
    PERFORM 1 FROM managed_source_heads h
        WHERE h.catalog_name=NEW.catalog_name AND h.catalog_incarnation=NEW.catalog_incarnation
          AND h.tenant_id=NEW.tenant_id AND h.table_id=NEW.table_id AND h.generation=NEW.generation
        FOR UPDATE;
    IF EXISTS (SELECT 1 FROM managed_source_logical_row_epochs e
        WHERE e.catalog_name=NEW.catalog_name AND e.catalog_incarnation=NEW.catalog_incarnation
          AND e.tenant_id=NEW.tenant_id AND e.table_id=NEW.table_id AND e.generation=NEW.generation) THEN
        RAISE EXCEPTION 'Legacy source write lacks qualified logical row identity proof';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_managed_source_legacy_row_publication
    BEFORE INSERT OR UPDATE OF state ON managed_source_publications
    FOR EACH ROW EXECUTE FUNCTION guard_managed_source_legacy_row_publication();

-- The sole active epoch must identify the current accepted head. An unaccepted candidate may
-- still own uploads or a conflicting publication; creating the epoch must not invalidate it.
CREATE FUNCTION guard_managed_source_logical_row_epoch() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    current_head managed_source_heads%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'Logical row identity epoch cannot be removed';
    ELSIF TG_OP='UPDATE' THEN
        IF ROW(NEW.catalog_name,NEW.catalog_incarnation,NEW.tenant_id,NEW.table_id,NEW.generation,
               NEW.activation_version,NEW.activation_fingerprint,NEW.contract_version,NEW.field_name,NEW.field_id,
               NEW.physical_schema_sha256)
          IS DISTINCT FROM ROW(OLD.catalog_name,OLD.catalog_incarnation,OLD.tenant_id,OLD.table_id,OLD.generation,
               OLD.activation_version,OLD.activation_fingerprint,OLD.contract_version,OLD.field_name,OLD.field_id,
               OLD.physical_schema_sha256)
          OR NEW.next_row_id<OLD.next_row_id THEN
            RAISE EXCEPTION 'Logical row identity epoch and allocated IDs are immutable';
        END IF;
        RETURN NEW;
    END IF;

    SELECT * INTO current_head FROM managed_source_heads h
        WHERE h.catalog_name=NEW.catalog_name AND h.catalog_incarnation=NEW.catalog_incarnation
          AND h.tenant_id=NEW.tenant_id AND h.table_id=NEW.table_id AND h.generation=NEW.generation
        FOR UPDATE;
    IF NOT FOUND OR current_head.visible_version<>NEW.activation_version
      OR current_head.schema_sha256<>NEW.physical_schema_sha256 OR NOT EXISTS (
        SELECT 1 FROM managed_source_publications p
        WHERE p.fingerprint=NEW.activation_fingerprint AND p.state='ACCEPTED'
          AND p.catalog_name=NEW.catalog_name AND p.catalog_incarnation=NEW.catalog_incarnation
          AND p.tenant_id=NEW.tenant_id AND p.table_id=NEW.table_id AND p.generation=NEW.generation
          AND p.published_version=NEW.activation_version AND p.schema_sha256=NEW.physical_schema_sha256
          AND p.dataset_uri=current_head.dataset_uri
    ) THEN RAISE EXCEPTION 'Logical row identity epoch requires its exact current accepted snapshot'; END IF;
    IF EXISTS (SELECT 1 FROM managed_source_publications p
        WHERE p.catalog_name=NEW.catalog_name AND p.catalog_incarnation=NEW.catalog_incarnation
          AND p.tenant_id=NEW.tenant_id AND p.table_id=NEW.table_id AND p.generation=NEW.generation
          AND p.state IN ('PREPARING','PREPARED')) THEN
        RAISE EXCEPTION 'Logical row identity epoch cannot cross an unpublished source candidate';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_managed_source_logical_row_epoch
    BEFORE INSERT OR UPDATE OR DELETE ON managed_source_logical_row_epochs
    FOR EACH ROW EXECUTE FUNCTION guard_managed_source_logical_row_epoch();
CREATE FUNCTION reject_managed_source_logical_row_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Logical row identity allocation history cannot be truncated';
END;
$$;
CREATE TRIGGER retain_logical_row_epoch_on_truncate BEFORE TRUNCATE ON managed_source_logical_row_epochs
    FOR EACH STATEMENT EXECUTE FUNCTION reject_managed_source_logical_row_truncate();
CREATE TRIGGER retain_logical_row_ranges_on_truncate BEFORE TRUNCATE ON managed_source_logical_row_ranges
    FOR EACH STATEMENT EXECUTE FUNCTION reject_managed_source_logical_row_truncate();
CREATE FUNCTION reject_managed_source_logical_row_range_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Logical row identity ranges are permanent';
END;
$$;
CREATE TRIGGER retain_logical_row_range BEFORE UPDATE OR DELETE ON managed_source_logical_row_ranges
    FOR EACH ROW EXECUTE FUNCTION reject_managed_source_logical_row_range_mutation();
