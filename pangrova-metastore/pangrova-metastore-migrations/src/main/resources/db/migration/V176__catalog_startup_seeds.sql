-- Startup is a one-time seed, not a reconciler. Pin its original immutable
-- descriptor after ALTER/DROP/re-CREATE so restarts cannot resurrect it.
CREATE TABLE catalog_startup_seeds (
    name VARCHAR(255) PRIMARY KEY,
    incarnation_id VARCHAR(36) NOT NULL,
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision = 1),
    FOREIGN KEY (name, incarnation_id, revision)
        REFERENCES catalog_descriptor_revisions (name, incarnation_id, revision)
        DEFERRABLE INITIALLY DEFERRED
);
CREATE FUNCTION reject_catalog_startup_seed_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Catalog startup receipts are immutable';
END;
$$;
CREATE TRIGGER catalog_startup_seeds_immutable
BEFORE UPDATE OR DELETE ON catalog_startup_seeds
FOR EACH ROW EXECUTE FUNCTION reject_catalog_startup_seed_mutation();
