-- Model authority is exactly the MODEL privilege grant set. These per-model role columns
-- duplicated that decision with a second, invisible one: they named roles that no GRANT or
-- REVOKE could create or withdraw, and they were matched against direct role assignments only,
-- so a role reached through an identity-group mapping never satisfied them. Role removal already
-- deletes the role's grants through this same trigger, so no column cleanup remains to do.
SELECT pg_advisory_xact_lock(207578817, 1);

CREATE OR REPLACE FUNCTION pangrova_role_drop_cleanup()
RETURNS trigger LANGUAGE plpgsql AS $cleanup$
BEGIN
    DELETE FROM security_grants WHERE role_name=OLD.role_name;
    DELETE FROM pangrova_user_roles WHERE role_name=OLD.role_name;
    DELETE FROM pangrova_group_roles WHERE role_name=OLD.role_name;
    RETURN OLD;
END
$cleanup$;

ALTER TABLE pangrova_embedding_models DROP COLUMN admin_role;
ALTER TABLE pangrova_embedding_models DROP COLUMN usage_role;
