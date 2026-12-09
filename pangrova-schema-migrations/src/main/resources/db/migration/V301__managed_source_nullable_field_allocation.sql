-- Reserve one proposed nullable field identity within the existing immutable
-- source mutation intent. This is not an SDK allocation proof, publication,
-- physical member reservation or new public operation.
ALTER TABLE managed_source_mutation_intents
    DROP CONSTRAINT managed_source_mutation_change_shape,
    ADD COLUMN field_arrow_schema BYTEA,
    ADD COLUMN field_allocation_id TEXT,
    ADD CONSTRAINT managed_source_mutation_change_shape CHECK(
        (operation='RENAME_COLUMN' AND target_schema_sha256<>base_schema_sha256
            AND field_id IS NOT NULL AND source_name IS NOT NULL
            AND target_name IS NOT NULL AND target_name<>source_name
            AND selected_row_ids IS NULL AND target_row_count IS NULL
            AND field_arrow_schema IS NULL AND field_allocation_id IS NULL)
        OR (operation='DROP_COLUMN' AND target_schema_sha256<>base_schema_sha256
            AND field_id IS NOT NULL AND source_name IS NOT NULL AND lower(source_name)<>'_pangrova_logical_row_id'
            AND target_name IS NULL AND selected_row_ids IS NULL AND target_row_count IS NULL
            AND field_arrow_schema IS NULL AND field_allocation_id IS NULL)
        OR (operation='DELETE_ROWS' AND target_schema_sha256=base_schema_sha256
            AND field_id IS NULL AND source_name IS NULL AND target_name IS NULL
            AND selected_row_ids IS NOT NULL AND cardinality(selected_row_ids) BETWEEN 1 AND 4096
            AND array_ndims(selected_row_ids)=1 AND array_lower(selected_row_ids,1)=1
            AND array_position(selected_row_ids,NULL) IS NULL AND target_row_count IS NOT NULL
            AND target_row_count>=0 AND target_row_count=row_count-cardinality(selected_row_ids)
            AND field_arrow_schema IS NULL AND field_allocation_id IS NULL)
        OR (operation='ADD_NULL_COLUMN' AND target_schema_sha256<>base_schema_sha256
            AND field_id IS NOT NULL AND source_name IS NULL
            AND target_name IS NOT NULL AND lower(target_name)<>'_pangrova_logical_row_id'
            AND selected_row_ids IS NULL AND target_row_count IS NULL
            AND field_arrow_schema IS NOT NULL AND octet_length(field_arrow_schema) BETWEEN 1 AND 65536
            AND field_allocation_id IS NOT NULL AND field_allocation_id ~ '^[0-9a-f]{64}$')
    );

-- Recording a proposed allocation must not activate the existing rename/drop
-- preparation chain. The independent SDK allocation observation and adoption
-- contract must be qualified before enabling preparation of this operation.
CREATE FUNCTION require_qualified_source_nullable_field_preparation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM managed_source_mutation_intents
        WHERE execution_id=NEW.execution_id AND operation='ADD_NULL_COLUMN') THEN
        RAISE EXCEPTION 'Nullable field allocation is reserved, not qualified for mutation preparation';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER managed_source_nullable_field_preparation_guard
    BEFORE INSERT ON managed_source_mutation_preparations
    FOR EACH ROW EXECUTE FUNCTION require_qualified_source_nullable_field_preparation();
