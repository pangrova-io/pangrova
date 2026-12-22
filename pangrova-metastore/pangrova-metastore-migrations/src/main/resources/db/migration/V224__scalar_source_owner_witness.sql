-- The immutable selected source and its physical incarnation are distinct.
-- Historical scalar publications and Native artifacts carry no new witness.
-- Never derive an owner from a prior snapshot/selected-source digest.
ALTER TABLE index_generation_manifests
    ADD COLUMN scalar_source_owner_identity VARCHAR(64),
    ADD COLUMN scalar_source_authority_sha256 VARCHAR(64);

ALTER TABLE index_generation_manifests
    ADD CONSTRAINT index_generation_scalar_owner_witness CHECK (
        (
            writer_build_id = 'pangrova-scalar-selected-source-owner-v4'
            AND scalar_source_owner_identity IS NOT NULL
            AND scalar_source_owner_identity ~ '^[0-9a-f]{64}$'
            AND scalar_source_authority_sha256 IS NOT NULL
            AND scalar_source_authority_sha256 ~ '^[0-9a-f]{64}$'
        ) OR (
            writer_build_id <> 'pangrova-scalar-selected-source-owner-v4'
            AND scalar_source_owner_identity IS NULL
            AND scalar_source_authority_sha256 IS NULL
        )
    );
