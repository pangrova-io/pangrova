-- Bind the first dispatch to the immutable allocation recorded in the original catalog intent.
ALTER TABLE managed_source_mutation_preparations ADD COLUMN field_allocation_id TEXT;

CREATE OR REPLACE FUNCTION require_qualified_source_nullable_field_preparation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    original_allocation TEXT;
BEGIN
    SELECT field_allocation_id INTO STRICT original_allocation
        FROM managed_source_mutation_intents WHERE execution_id = NEW.execution_id;
    IF NEW.field_allocation_id IS DISTINCT FROM original_allocation THEN
        RAISE EXCEPTION 'Schema preparation differs from its original field allocation';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER managed_source_nullable_field_preparation_update_guard
    BEFORE UPDATE OF execution_id, field_allocation_id ON managed_source_mutation_preparations
    FOR EACH ROW EXECUTE FUNCTION require_qualified_source_nullable_field_preparation();
