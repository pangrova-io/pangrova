-- Retire the two unused V26 relations only after all concurrent writers have left.
-- Flyway holds both locks through the empty check and transactional DDL. A fixed
-- transaction snapshot could miss a writer that committed while the lock waited.
LOCK TABLE semantic_view_versions, semantic_view_active_versions IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'Semantic View retirement requires READ COMMITTED isolation';
    END IF;
    IF EXISTS (SELECT 1 FROM semantic_view_versions)
        OR EXISTS (SELECT 1 FROM semantic_view_active_versions) THEN
        RAISE EXCEPTION 'Cannot retire nonempty PostgreSQL Semantic View tables';
    END IF;
END;
$$;

DROP TABLE semantic_view_active_versions;
DROP TABLE semantic_view_versions;
