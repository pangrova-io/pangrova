-- Capture the actual selected physical owner before any construction pin
-- side effect. Historical unknown rows remain unqualified and retained.
ALTER TABLE index_scalar_snapshot_pins
    ADD COLUMN physical_owner_identity VARCHAR(64)
    CHECK (physical_owner_identity ~ '^[0-9a-f]{64}$');
