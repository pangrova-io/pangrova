package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.streaming.api.checkpoint.StreamState;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Carries the persisted stream subject into connector write and commit authorization. */
record StreamConnectorSession(
        String catalog, String schema, String tenantId, String principal) implements ConnectorSession {
    /** Creates the connector session used by Worker-dispatched CDC writes for a stream. */
    static ConnectorSession sessionFor(StreamState state) {
        if (state.tenantId().isBlank()) {
            throw new IllegalArgumentException("CDC stream tenant identity must not be blank");
        }
        if (state.creatorIdentity() == null || state.creatorIdentity().isBlank()) {
            throw new IllegalArgumentException("CDC stream creator identity must not be blank");
        }
        QualifiedTableName ref = QualifiedTableName.resolve(List.of(state.targetTable().split("\\.")));
        return new StreamConnectorSession(ref.catalog(), ref.schema(), state.tenantId(), state.creatorIdentity());
    }

    @Override
    public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
        return Optional.empty();
    }

    @Override
    public String getUser() {
        return principal;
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
        return Map.of("tenant_id", tenantId);
    }
}
