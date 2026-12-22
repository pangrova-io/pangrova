-- External Lance snapshot registrations from the REST API.
-- Each registration is one immutable snapshot declaration from an external producer;
-- the coordinator persists them so query planning can discover available versions.
CREATE TABLE lance_snapshot_registrations (
    dataset_uri TEXT NOT NULL CHECK(btrim(dataset_uri)<>'' AND octet_length(dataset_uri) <= 8192),
    version BIGINT NOT NULL CHECK(version > 0),
    manifest_path TEXT NOT NULL CHECK(btrim(manifest_path)<>'' AND octet_length(manifest_path) <= 4096),
    manifest_sha256 TEXT NOT NULL CHECK(manifest_sha256 ~ '^[0-9a-f]{64}$'),
    schema_sha256 TEXT NOT NULL CHECK(schema_sha256 ~ '^[0-9a-f]{64}$'),
    registered_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (dataset_uri, version)
);
-- Listing by dataset is the only query shape; the PK covers it directly.
CREATE INDEX lance_snapshot_registrations_dataset ON lance_snapshot_registrations(dataset_uri);

-- Registrations are append-only: an external producer registers one version at most once.
CREATE FUNCTION guard_lance_snapshot_registration_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'Lance snapshot registration is immutable';
END;
$$;
CREATE TRIGGER lance_snapshot_registration_immutable
BEFORE UPDATE OR DELETE ON lance_snapshot_registrations
FOR EACH ROW EXECUTE FUNCTION guard_lance_snapshot_registration_immutable();
