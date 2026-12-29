-- Lock before inspecting all four relations. A fixed snapshot could miss a
-- writer that committed while this migration was waiting for the locks.
LOCK TABLE quality_rules, quality_check_results, quality_rule_identity, governance_audit_trail
    IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'Governance retirement requires READ COMMITTED isolation';
    END IF;
    IF EXISTS (SELECT 1 FROM quality_rules)
        OR EXISTS (SELECT 1 FROM quality_check_results)
        OR EXISTS (SELECT 1 FROM quality_rule_identity)
        OR EXISTS (SELECT 1 FROM governance_audit_trail) THEN
        RAISE EXCEPTION 'Cannot retire nonempty PostgreSQL Governance tables';
    END IF;
END;
$$;

DROP TABLE quality_check_results;
DROP FUNCTION guard_quality_result_version();
DROP TABLE quality_rules;
DROP TABLE quality_rule_identity;
DROP TABLE governance_audit_trail;
