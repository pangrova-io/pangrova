-- The tenant is the enforcement domain, even when a table is shared.
DROP INDEX quality_rule_name_owner;
CREATE UNIQUE INDEX quality_rule_name_owner
    ON quality_rules(table_id, execution_tenant, rule_name) NULLS NOT DISTINCT
    WHERE table_id IS NOT NULL;
