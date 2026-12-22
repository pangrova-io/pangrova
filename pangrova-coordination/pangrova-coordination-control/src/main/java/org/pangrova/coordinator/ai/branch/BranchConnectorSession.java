package org.pangrova.coordinator.ai.branch;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.query.statement.ControlledTableMaintenance;

import java.util.Map;
import java.util.Optional;

/**
 * Minimal ConnectorSession for branch/tag DDL operations.
 */
record BranchConnectorSession(String catalog, String schema) implements ConnectorSession {
    @Override
    public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
        return java.util.Optional.empty();
    }

    @Override
    public String getUser() {
        return "system";
    }

    @Override
    public Optional<String> getCatalog() {
        return Optional.of(catalog);
    }

    @Override
    public Optional<String> getSchema() {
        return Optional.of(schema);
    }

    @Override
    public Map<String, String> getProperties() {
        return Map.of("tenant_id", ControlledTableMaintenance.SYSTEM_TENANT);
    }
}
