-- External Dataset media custody may alias the original immutable storage profile.
-- Candidate lookup uses bounded hash keys, never a scope hash as object authority.
-- The retirement admission query still requires exact provider, object key and version.
CREATE INDEX managed_lance_blob_stage_verified_object_identity
    ON managed_lance_blob_stage_members(provider,md5(object_key),md5(version_id))
    WHERE state='VERIFIED';
