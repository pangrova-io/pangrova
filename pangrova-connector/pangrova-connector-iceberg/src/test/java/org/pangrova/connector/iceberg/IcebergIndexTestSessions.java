package org.pangrova.connector.iceberg;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;

import java.util.Map;
import java.util.Optional;

/** Authenticated scope used by the physical SDK index fixtures. */
public final class IcebergIndexTestSessions {
    private IcebergIndexTestSessions() { }

    public static ConnectorSession scoped(String catalog, String schema) {
        return new ConnectorSession() {
            @Override public String getUser() { return "index-test"; }
            @Override public Optional<String> getCatalog() { return Optional.of(catalog); }
            @Override public Optional<String> getSchema() { return Optional.of(schema); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "test-tenant"); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        };
    }
}
