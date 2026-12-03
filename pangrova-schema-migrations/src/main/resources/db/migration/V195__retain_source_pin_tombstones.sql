-- Pin and terminal owner release evidence survive the SQL head, catalog route reconfiguration
-- and query journal retention. Existing rows are not recategorized or backfilled.
CREATE INDEX managed_source_retained_snapshot_evidence
    ON managed_source_retained_snapshot_pins(fingerprint);

CREATE FUNCTION protect_managed_source_retained_pin() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Source pin and terminal release evidence is immutable'; END IF;
    IF TG_OP='INSERT' THEN
        IF trim(NEW.owner_namespace)='' OR trim(NEW.owner_attempt)=''
            OR NOT EXISTS (SELECT 1 FROM managed_source_publications p
                WHERE p.fingerprint=NEW.fingerprint AND p.state='ACCEPTED'
                    AND p.catalog_name=NEW.catalog_name AND p.catalog_incarnation=NEW.catalog_incarnation
                    AND p.tenant_id=NEW.tenant_id AND p.table_id=NEW.table_id
                    AND p.published_version=NEW.published_version FOR SHARE) THEN
            RAISE EXCEPTION 'Source pin requires its original accepted publication and exact owner';
        END IF;
        RETURN NEW;
    END IF;
    IF ROW(OLD.catalog_name,OLD.catalog_incarnation,OLD.tenant_id,OLD.table_id,OLD.published_version,
           OLD.fingerprint,OLD.owner_namespace,OLD.owner_generation,OLD.owner_attempt,OLD.pinned_at)
       IS DISTINCT FROM
       ROW(NEW.catalog_name,NEW.catalog_incarnation,NEW.tenant_id,NEW.table_id,NEW.published_version,
           NEW.fingerprint,NEW.owner_namespace,NEW.owner_generation,NEW.owner_attempt,NEW.pinned_at)
       OR (OLD.released_at IS NOT NULL AND OLD.released_at IS DISTINCT FROM NEW.released_at) THEN
        RAISE EXCEPTION 'Source pin identity and terminal release evidence is immutable';
    END IF;
    -- The existing authorized owner transaction alone may move an active pin to its
    -- irreversible terminal tombstone. It may also insert a tombstone for an uncertain prior pin.
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_managed_source_retained_pin BEFORE INSERT OR UPDATE OR DELETE
    ON managed_source_retained_snapshot_pins FOR EACH ROW EXECUTE FUNCTION protect_managed_source_retained_pin();

CREATE FUNCTION retain_managed_source_retained_pin_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Source pin and terminal release evidence is immutable';
END;
$$;
CREATE TRIGGER protect_managed_source_retained_pin_truncate BEFORE TRUNCATE
    ON managed_source_retained_snapshot_pins FOR EACH STATEMENT
    EXECUTE FUNCTION retain_managed_source_retained_pin_truncate();

-- V168's FK retains the membership row but does not freeze the original manifest/schema
-- evidence. A released pin must never be reinterpreted as a release of another publication.
CREATE FUNCTION protect_pinned_managed_source_publication() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state='ACCEPTED' AND EXISTS (SELECT 1 FROM managed_source_retained_snapshot_pins r
        WHERE r.fingerprint=OLD.fingerprint) THEN
        IF TG_OP='DELETE' THEN
            RAISE EXCEPTION 'Pinned accepted source identity and evidence is immutable';
        END IF;
        IF ROW(OLD.fingerprint,OLD.execution_id,OLD.catalog_name,OLD.catalog_incarnation,OLD.catalog_revision,
               OLD.tenant_id,OLD.schema_name,OLD.table_name,OLD.table_id,OLD.dataset_uri,OLD.generation,
               OLD.base_revision,OLD.base_version,OLD.state,OLD.manifest_relative_path,OLD.published_version,
               OLD.schema_sha256,OLD.manifest_sha256,OLD.manifest_size,OLD.naming_scheme,OLD.row_count,
               OLD.payload,OLD.inherited_membership,OLD.exact_revision_scope_sha256)
           IS DISTINCT FROM
           ROW(NEW.fingerprint,NEW.execution_id,NEW.catalog_name,NEW.catalog_incarnation,NEW.catalog_revision,
               NEW.tenant_id,NEW.schema_name,NEW.table_name,NEW.table_id,NEW.dataset_uri,NEW.generation,
               NEW.base_revision,NEW.base_version,NEW.state,NEW.manifest_relative_path,NEW.published_version,
               NEW.schema_sha256,NEW.manifest_sha256,NEW.manifest_size,NEW.naming_scheme,NEW.row_count,
               NEW.payload,NEW.inherited_membership,NEW.exact_revision_scope_sha256) THEN
            RAISE EXCEPTION 'Pinned accepted source identity and evidence is immutable';
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_pinned_managed_source_publication BEFORE UPDATE OR DELETE ON managed_source_publications
    FOR EACH ROW EXECUTE FUNCTION protect_pinned_managed_source_publication();
