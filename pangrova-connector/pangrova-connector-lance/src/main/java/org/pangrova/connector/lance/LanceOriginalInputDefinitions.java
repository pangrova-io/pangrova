package org.pangrova.connector.lance;

import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.metadata.OriginalInputDefinitionScope;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.Optional;

/** Private initial OSS metadata only; query properties are never an admission source. */
final class LanceOriginalInputDefinitions {
    private LanceOriginalInputDefinitions() {}

    static OriginalInputDefinitionScope require(ConnectorSession session, String catalog,
            String tenant, SchemaTableName table) {
        return scope(session, catalog, tenant, table).orElseThrow(() ->
                new IllegalStateException("Private OSS Blob requires the admitted query's original definition scope"));
    }

    static Optional<OriginalInputDefinitionScope> scope(ConnectorSession session, String catalog,
            String tenant, SchemaTableName table) {
        return session.getQueryAuthority().filter(authority -> !authority.isClosed())
                .filter(ConnectorMetadataScope.class::isInstance).map(ConnectorMetadataScope.class::cast)
                .flatMap(authority -> authority.originalInputDefinition().filter(scope ->
                        scope.executionId().equals(authority.queryId()) && scope.tenant().equals(tenant)
                                && scope.table().equals(
                                        new QualifiedTableName(catalog, table.schema(), table.table()))));
    }
}
