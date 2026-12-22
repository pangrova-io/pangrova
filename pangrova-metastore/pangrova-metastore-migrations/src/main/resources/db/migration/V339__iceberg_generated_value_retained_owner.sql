-- The existing accepted-publication owner now also retains an independent generated-value generation.
-- The original Dataset identity, publication receipt and terminal retirement guards remain unchanged.
ALTER TABLE iceberg_retained_publication_owners
    DROP CONSTRAINT iceberg_retained_publication_owners_owner_id_check,
    ADD CONSTRAINT iceberg_retained_publication_owners_owner_id_check CHECK (
        owner_id ~ '^training-dataset:[0-9a-f]{64}:generation:0:attempt:dataset-v1$'
        OR owner_id ~ '^generated-value-generation:[0-9a-f]{64}:generation:0:attempt:generated-v1$');
