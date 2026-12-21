package org.pangrova.coordinator.query.statement;

import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.Map;
import java.util.Set;

/** Explicit authenticated scope for statement and connector lifecycle unit fixtures. */
public final class StatementTestSessions {
    private StatementTestSessions() {}

    public static QuerySession context() {
        return new QuerySession("statement-query", Map.of("catalog", "test_cat", "schema", "default"),
                new UserIdentity("statement-user", Set.of(), Map.of(), Instant.EPOCH), "tenant-a", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    public static ConnectorSession connector(String catalog, String schema) {
        return SessionContextConverter.toConnectorSession(context(), catalog, schema);
    }

    public static StatementExecutionContext executionContext() {
        var session = context();
        return new StatementExecutionContext(null, session.queryId(), session);
    }
}
