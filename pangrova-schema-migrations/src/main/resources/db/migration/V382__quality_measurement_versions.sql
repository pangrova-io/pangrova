-- Store the bytes that were evaluated, never the definition visible when an
-- asynchronous result happens to arrive. An unversioned result cannot acquire
-- evidence later by joining its numeric id to a replacement rule.
ALTER TABLE quality_check_results
    ADD COLUMN rule_definition TEXT,
    ADD COLUMN rule_sha256 TEXT,
    ADD COLUMN source_snapshots JSONB,
    ADD COLUMN includes_append BOOLEAN,
    ADD CONSTRAINT quality_measurement_version CHECK (
        (rule_definition IS NULL AND rule_sha256 IS NULL AND source_snapshots IS NULL AND includes_append IS NULL)
        OR (table_id IS NOT NULL AND includes_append IS NOT NULL
            AND rule_sha256=encode(sha256(convert_to(rule_definition,'UTF8')),'hex')
            AND rule_definition::jsonb->>'ruleId'=rule_id::text
            AND rule_definition::jsonb->>'tableId'=table_id::text
            AND rule_definition::jsonb->>'tableName'=table_name
            AND rule_definition::jsonb->>'ruleName'=rule_name
            AND rule_definition::jsonb->>'severity'=severity
            AND jsonb_typeof(rule_definition::jsonb->'executionIdentity')='object'
            AND jsonb_typeof(source_snapshots)='object') IS TRUE);

CREATE FUNCTION guard_quality_result_version() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Recorded quality measurements cannot be rewritten';
END $$;

CREATE TRIGGER quality_result_version_no_rewrite BEFORE UPDATE ON quality_check_results
    FOR EACH ROW WHEN (OLD.rule_sha256 IS NOT NULL OR NEW.rule_sha256 IS NOT NULL)
    EXECUTE FUNCTION guard_quality_result_version();
