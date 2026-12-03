-- Extend the existing immutable requested schema-transition authority; no
-- existing intent, accepted manifest, membership or retention row is rewritten.
-- DROP_COLUMN has no target column name. It never grants a physical deletion.
-- The original target-name check remains valid for rename; NULL passes it,
-- and the new operation-shape check requires NULL only for drop.
ALTER TABLE managed_source_schema_evolution_intents
    DROP CONSTRAINT managed_source_schema_evolution_intents_operation_check,
    ALTER COLUMN target_name DROP NOT NULL,
    ADD CONSTRAINT managed_source_schema_evolution_change_shape CHECK (
        (operation='RENAME_COLUMN' AND target_name IS NOT NULL
            AND length(target_name) BETWEEN 1 AND 1024 AND btrim(target_name)<>''
            AND target_name<>source_name)
        OR (operation='DROP_COLUMN' AND target_name IS NULL
            AND lower(source_name)<>'_pangrova_logical_row_id')
    );
