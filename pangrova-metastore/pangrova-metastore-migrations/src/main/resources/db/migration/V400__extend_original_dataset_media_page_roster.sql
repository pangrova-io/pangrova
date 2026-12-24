-- Increase only the bounded original media roster (32 immutable 8-member pages).
-- Never rewrite existing roots, order, page commitments, source identities or release evidence.
ALTER TABLE training_dataset_external_media_pages
    DROP CONSTRAINT training_dataset_external_media_pages_ordinal_check,
    ADD CONSTRAINT training_dataset_external_media_pages_ordinal_check
        CHECK (ordinal >= 0 AND ordinal < 32);

ALTER TABLE training_dataset_external_media_roots
    DROP CONSTRAINT dataset_external_media_paged_root,
    ADD CONSTRAINT dataset_external_media_paged_root
        CHECK (proof_metadata ? 'memberCount' AND jsonb_typeof(proof_metadata->'memberCount') = 'number'
            AND (proof_metadata->>'memberCount')::integer BETWEEN 1 AND 256
            AND NOT (proof_metadata ? 'members'));
