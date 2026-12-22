-- Resolve the existing Stage child guard in the metadata schema owned by this migration.
-- Production uses public; isolated database fixtures may use another metadata schema.
-- Quote the schema once here, not from the caller's runtime search path.
DO $migration$
DECLARE owner_schema TEXT := current_schema();
BEGIN
    IF to_regprocedure(format('%I.reject_unqualified_stage_exact_child()',owner_schema)) IS NULL THEN
        RAISE EXCEPTION 'Existing Stage child admission function is absent from migration schema';
    END IF;
    EXECUTE format($definition$
CREATE OR REPLACE FUNCTION %1$I.reject_unqualified_stage_exact_child() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE child TEXT;
BEGIN
    IF TG_TABLE_NAME IN ('execution_anchor','managed_source_publications') THEN
        child := NEW.execution_id;
    ELSE
        child := NEW.query_id;
    END IF;
    PERFORM pg_advisory_xact_lock(207578820,hashtext(child));
    IF EXISTS(SELECT 1 FROM %1$I.stage_import_write_bindings WHERE child_execution_id=child
                  AND publication_mode='EXACT_VERSIONED') THEN
        RAISE EXCEPTION 'Private exact Stage intent has no qualified child admission';
    END IF;
    RETURN NEW;
END;
$$;
$definition$,owner_schema);
END;
$migration$;
