-- Historical observed bytes have no authority over external retention, reads or deletion.
CREATE TABLE external_lance_registration_evidence (
    catalog_name TEXT NOT NULL, catalog_incarnation TEXT NOT NULL, tenant_id TEXT NOT NULL,
    registration_id TEXT NOT NULL,
    evidence_sha256 TEXT NOT NULL CHECK(evidence_sha256 ~ '^[0-9a-f]{64}$'),
    evidence BYTEA NOT NULL CHECK(octet_length(evidence) BETWEEN 1 AND 8388608
        AND encode(sha256(evidence),'hex')=evidence_sha256),
    PRIMARY KEY(catalog_name,catalog_incarnation,tenant_id,registration_id),
    UNIQUE(tenant_id,evidence_sha256),
    FOREIGN KEY(catalog_name,catalog_incarnation,tenant_id,registration_id)
        REFERENCES external_source_registration_ids(catalog_name,catalog_incarnation,tenant_id,registration_id)
);
-- Bind each new receipt to the live V161 registration before it becomes historical.
CREATE FUNCTION admit_external_lance_registration_evidence() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    envelope JSONB := convert_from(NEW.evidence,'UTF8')::jsonb;
    observed JSONB := envelope->'registration';
BEGIN
    PERFORM 1 FROM external_source_registrations r JOIN catalog_definitions d ON d.name=r.catalog_name
        AND d.incarnation_id=r.catalog_incarnation AND d.revision=r.origin_revision
        AND d.provider='lance' AND d.state='ACTIVE'
        WHERE (r.catalog_name,r.catalog_incarnation,r.tenant_id,r.registration_id)=
              (NEW.catalog_name,NEW.catalog_incarnation,NEW.tenant_id,NEW.registration_id)
        AND (envelope#>>'{deployment,catalog}',envelope#>>'{deployment,incarnation}',
             (envelope#>>'{deployment,revision}')::bigint)=(r.catalog_name,r.catalog_incarnation,r.origin_revision)
        AND (observed#>>'{key,tenant}',observed#>>'{key,table,schema}',observed#>>'{key,table,table}',
             observed->>'registrationId',observed->>'datasetUri',(observed->>'version')::bigint,
             (observed->>'originRevision')::bigint)=(r.tenant_id,r.schema_name,r.table_name,r.registration_id,
             r.dataset_uri,r.source_version,r.origin_revision)
        AND decode(observed->>'schemaSha256','base64')=r.schema_sha256
        AND decode(observed->>'manifestSha256','base64')=r.manifest_sha256
        AND decode(observed->>'payload','base64')=r.payload
        AND jsonb_typeof(envelope->'objects')='array' AND jsonb_array_length(envelope->'objects') BETWEEN 1 AND 4096
        FOR SHARE OF r,d;
    IF NOT FOUND THEN RAISE EXCEPTION 'External Lance evidence requires its original active registration'; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER external_lance_registration_evidence_admitted BEFORE INSERT ON external_lance_registration_evidence
    FOR EACH ROW EXECUTE FUNCTION admit_external_lance_registration_evidence();

CREATE FUNCTION guard_external_lance_registration_evidence() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'An external Lance registration observation is immutable';
END;
$$;
CREATE TRIGGER external_lance_registration_evidence_immutable
    BEFORE UPDATE OR DELETE ON external_lance_registration_evidence
    FOR EACH ROW EXECUTE FUNCTION guard_external_lance_registration_evidence();

CREATE TABLE external_lance_evidence_owners (
    tenant_id TEXT NOT NULL, owner_id TEXT NOT NULL CHECK(octet_length(owner_id) BETWEEN 1 AND 512),
    evidence_sha256 TEXT NOT NULL, revoked_at TIMESTAMPTZ,
    PRIMARY KEY(tenant_id,owner_id),
    FOREIGN KEY(tenant_id,evidence_sha256) REFERENCES external_lance_registration_evidence(tenant_id,evidence_sha256)
);
CREATE FUNCTION guard_external_lance_evidence_owner() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.revoked_at IS NULL THEN
            PERFORM 1 FROM external_lance_registration_evidence e JOIN external_source_registrations r
                USING(catalog_name,catalog_incarnation,tenant_id,registration_id)
                WHERE e.tenant_id=NEW.tenant_id AND e.evidence_sha256=NEW.evidence_sha256 FOR SHARE OF r;
            IF NOT FOUND THEN RAISE EXCEPTION 'External Lance evidence owner requires the active registration'; END IF;
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' OR ROW(NEW.tenant_id,NEW.owner_id,NEW.evidence_sha256)
        IS DISTINCT FROM ROW(OLD.tenant_id,OLD.owner_id,OLD.evidence_sha256)
        OR OLD.revoked_at IS NOT NULL OR NEW.revoked_at IS NULL THEN
        RAISE EXCEPTION 'An external Lance evidence owner can only be terminally revoked';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER external_lance_evidence_owner_terminal BEFORE INSERT OR UPDATE OR DELETE ON external_lance_evidence_owners
    FOR EACH ROW EXECUTE FUNCTION guard_external_lance_evidence_owner();
