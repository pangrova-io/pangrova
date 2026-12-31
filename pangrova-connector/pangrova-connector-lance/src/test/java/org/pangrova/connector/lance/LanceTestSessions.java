package org.pangrova.connector.lance;

import org.pangrova.connector.api.session.ConnectorSession;

import java.util.Map;
import java.util.Optional;

final class LanceTestSessions {
    private LanceTestSessions() {}

    static ConnectorSession session(String tenant) {
        return session(tenant, "lance_catalog", "db");
    }

    static ConnectorSession session(String tenant, String catalog, String schema) {
        return new ConnectorSession() {
            @Override
            public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
                return Optional.empty();
            }

            @Override public String getUser() { return "test-user"; }
            @Override public Optional<String> getCatalog() { return Optional.of(catalog); }
            @Override public Optional<String> getSchema() { return Optional.of(schema); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", tenant); }
        };
    }
}
