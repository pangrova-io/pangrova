package org.pangrova.coordinator.ai.embedding;

import org.pangrova.query.api.session.QuerySession;
import org.pangrova.planner.analysis.AuthorizedRelation;

/** Trusted late binding to the sole authenticated SQL compiler, never a client plan supplier. */
@FunctionalInterface
public interface GeneratedSourceCompiler {
    AuthorizedRelation compile(String sql, QuerySession actor);

    /** Binds both existing protected compiler entries to the same process-owned dispatcher. */
    static GeneratedSourceCompiler fromDispatcher(
            java.util.function.Supplier<org.pangrova.coordinator.query.execution.QueryDispatcher> dispatcher) {
        return new GeneratedSourceCompiler() {
            private org.pangrova.coordinator.query.execution.QueryDispatcher current() {
                return java.util.Objects.requireNonNull(dispatcher.get(),
                        "QueryDispatcher not initialized for generated input compilation");
            }

            @Override
            public AuthorizedRelation compile(String sql, QuerySession actor) {
                return current().compileAuthorizedRelation(sql, actor);
            }

            @Override
            public AuthorizedRelation compileSelected(String sql, QuerySession actor,
                    org.pangrova.connector.api.metadata.table.QualifiedTableName source,
                    org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection) {
                return current().compileSelectedAuthorizedRelation(sql, actor, java.util.Map.of(source, selection),
                        java.util.Map.of());
            }
        };
    }

    /** The same original protected compiler, using the complete fixed physical source selection. */
    default AuthorizedRelation compileSelected(String sql, QuerySession actor,
            org.pangrova.connector.api.metadata.table.QualifiedTableName source,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection) {
        throw new IllegalStateException("Generated selected source compiler is unavailable");
    }
}
