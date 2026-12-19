package org.pangrova.coordinator.ai.embedding;

import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Exact readonly generated input compilation and observations from that same compiler invocation. */
final class GeneratedSourceReads {
    private GeneratedSourceReads() {}

    static ObservedRead compile(GeneratedSourceCompiler compiler, QualifiedTableName table,
                               List<String> columns, ConnectorSession session,
                                       ExecutionTraceContextFactory traceContexts) {
        if (compiler == null || columns.isEmpty()) {
            throw new AuthorizationDeniedException("Generated input requires the trusted protected relation compiler");
        }
        String tenant = session.getProperties().get("tenant_id");
        requireActor(session, tenant);
        String sql = "SELECT " + columns.stream().map(GeneratedSourceReads::quote)
                .collect(java.util.stream.Collectors.joining(",")) + " FROM "
                + quote(table.catalog()) + "." + quote(table.schema()) + "." + quote(table.table());
        var actor = new QuerySession("generated-input-" + UUID.randomUUID(),
                Map.of("catalog", table.catalog(), "schema", table.schema()),
                new UserIdentity(session.getUser(), Set.of(), Map.of("tenant_id", tenant), Instant.EPOCH),
                        tenant, java.util.Optional.empty(), traceContexts.capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        AuthorizedRelation compiled = compiler.compile(sql, actor);
        return observe(compiled, table, columns);
    }

    static ObservedRead compileSelected(GeneratedSourceCompiler compiler, QualifiedTableName table,
            List<String> columns, ConnectorSession session,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection,
            ExecutionTraceContextFactory traceContexts) {
        if (compiler == null || columns.isEmpty()) {
            throw new AuthorizationDeniedException("Generated input requires the trusted protected relation compiler");
        }
        String tenant = session.getProperties().get("tenant_id");
        requireActor(session, tenant);
        String sql = "SELECT " + columns.stream().map(GeneratedSourceReads::quote)
                .collect(java.util.stream.Collectors.joining(",")) + " FROM "
                + quote(table.catalog()) + "." + quote(table.schema()) + "." + quote(table.table());
        var owner = session.getQueryAuthority().orElseThrow(() ->
                new AuthorizationDeniedException("Generated selected compilation requires its actual metadata owner"));
        var actor = new QuerySession(owner.queryId(), Map.of("catalog", table.catalog(), "schema", table.schema()),
                new UserIdentity(session.getUser(), Set.of(), Map.of("tenant_id", tenant), Instant.EPOCH),
                tenant, java.util.Optional.of(owner), traceContexts.capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        if (selection.snapshotId().isPresent()) {
            var key = org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors.tableKey(
                    table.catalog(), table.schema(), table.table());
            actor = actor.withSourceSnapshots(Map.of(key, selection.snapshotId().getAsLong()));
        }
        var compiled = observe(compiler.compileSelected(sql, actor, table, selection), table, columns);
        if (compiled.relation().sources().get(0).readBinding().filter(selection::equals).isEmpty()) {
            throw new AuthorizationDeniedException("Generated compiler lost its original selected source");
        }
        return compiled;
    }

    private static ObservedRead observe(AuthorizedRelation compiled, QualifiedTableName table, List<String> columns) {
        if (!compiled.splitIndependent() || compiled.sources().size() != 1
                || !compiled.sources().get(0).qualifiedName().equals(table.toString())
                || !compiled.outputNames().equals(columns)) {
            throw new AuthorizationDeniedException("Generated input must compile its exact source and columns");
        }
        return new ObservedRead(compiled, compiled.requireReadPermissions().get(0));
    }

    private static void requireActor(ConnectorSession session, String tenant) {
        if (tenant == null || tenant.isBlank() || session.getUser() == null || session.getUser().isBlank()) {
            throw new AuthorizationDeniedException("Generated input requires its actual writer and tenant");
        }
    }

    private static String quote(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    record ObservedRead(AuthorizedRelation relation, DeferredAuthorizationScope.TablePermission permission) {}
}
