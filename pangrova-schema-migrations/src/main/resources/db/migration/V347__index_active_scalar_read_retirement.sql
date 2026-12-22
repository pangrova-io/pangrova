-- Recovery finds only the live, exact scalar holds for one original query.
-- The released rows remain immutable evidence and need not be in this index.
CREATE INDEX managed_source_scalar_read_retirement
    ON managed_source_retained_snapshot_pins(owner_namespace)
    WHERE released_at IS NULL AND owner_generation=0 AND owner_attempt=fingerprint;
