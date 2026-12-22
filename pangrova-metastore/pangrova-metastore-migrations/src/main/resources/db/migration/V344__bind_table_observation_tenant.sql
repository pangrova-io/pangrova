-- The authenticated namespace of a control registration is independent of the principal and table properties.
ALTER TABLE table_control_registry ADD COLUMN observation_tenant TEXT
    CHECK (observation_tenant IS NULL OR btrim(observation_tenant) <> '');
