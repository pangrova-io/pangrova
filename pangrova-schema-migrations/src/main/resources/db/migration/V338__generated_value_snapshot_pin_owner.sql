-- Keep the existing durable snapshot owner and reference ledger, but distinguish
-- generated values from the original integer-generation index owner.
ALTER TABLE artifact_snapshot_pins
    ADD COLUMN owner_kind VARCHAR(32) NOT NULL DEFAULT 'INDEX',
    ADD COLUMN generated_artifact_id VARCHAR(255),
    ADD COLUMN generated_generation VARCHAR(64),
    ADD COLUMN generated_identity JSONB;

ALTER TABLE artifact_snapshot_pins
    ALTER COLUMN index_id DROP NOT NULL,
    ALTER COLUMN generation DROP NOT NULL,
    ALTER COLUMN attempt_id DROP NOT NULL;

-- The original index columns are still mandatory for every existing and future
-- index owner. Only the independently typed generated-value owner uses the
-- hex-generation identity. Existing INDEX uniqueness is unchanged.
ALTER TABLE artifact_snapshot_pins
    ADD CONSTRAINT chk_snapshot_pin_owner_kind CHECK (
        (owner_kind = 'INDEX'
         AND index_id IS NOT NULL AND generation IS NOT NULL AND attempt_id IS NOT NULL
         AND generated_artifact_id IS NULL AND generated_generation IS NULL AND generated_identity IS NULL)
        OR
        (owner_kind = 'GENERATED_VALUE'
         AND index_id IS NULL AND generation IS NULL AND attempt_id IS NULL
         AND generated_artifact_id IS NOT NULL AND btrim(generated_artifact_id) <> ''
         AND generated_generation IS NOT NULL AND generated_generation ~ '^[0-9a-f]{64}$'
         AND generated_identity IS NOT NULL AND jsonb_typeof(generated_identity) = 'object')
    );

CREATE UNIQUE INDEX uq_generated_value_snapshot_pin_generation
    ON artifact_snapshot_pins (tenant_id, generated_artifact_id, generated_generation)
    WHERE owner_kind = 'GENERATED_VALUE';
