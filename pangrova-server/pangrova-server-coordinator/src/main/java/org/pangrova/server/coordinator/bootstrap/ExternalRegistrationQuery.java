package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.parser.api.ast.statement.ExternalTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Predicate;

/** The existing immutable DDL query and durable owner, shared by independent external format roles. */
final class ExternalRegistrationQuery {
    record Dependencies(Function<String, QueryStateMachine> queries,
            BiConsumer<CatalogDescriptor, String> currentCatalog, Predicate<ExecutionAnchor> currentExecution) {
        Dependencies {
            Objects.requireNonNull(queries);
            Objects.requireNonNull(currentCatalog);
            Objects.requireNonNull(currentExecution);
        }
    }

    private final Dependencies dependencies;
    private final Duration timeout;
    private final Clock clock;
    private final AntlrSqlParser parser = new AntlrSqlParser();

    ExternalRegistrationQuery(Dependencies dependencies, Duration timeout, Clock clock) {
        this.dependencies = Objects.requireNonNull(dependencies);
        this.timeout = Objects.requireNonNull(timeout);
        this.clock = Objects.requireNonNull(clock);
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("External registration requires an original query deadline");
        }
    }

    /** Require the original live table session before locating a durable query or registration. */
    static SourceTableKey sessionKey(CatalogDescriptor catalog, ConnectorSession session, SchemaTableName table) {
        String tenant = session.getProperties().get("tenant_id");
        if (tenant == null || tenant.isBlank() || session.getUser().isBlank()
                || !session.getCatalog().equals(Optional.of(catalog.name()))
                || !session.getSchema().equals(Optional.of(table.schema()))
                || session.getQueryAuthority().filter(owner -> !owner.isClosed()).isEmpty()
                || (!catalog.allowedTenants().isEmpty() && !catalog.allowedTenants().contains(tenant))) {
            throw new SecurityException("External registration requires its original live authorized table session");
        }
        return new SourceTableKey(tenant, table);
    }

    Original open(CatalogDescriptor catalog, ConnectorSession session, SourceTableKey key) {
        var authority = session.getQueryAuthority().orElseThrow();
        var state = dependencies.queries().apply(authority.queryId());
        if (state == null || !state.hasConnectorAuthority() || state.connectorAuthority() != authority
                || !state.hasJournalOwnership() || state.journalGrant() == null
                || !authority.queryId().equals(state.journalGrant().executionId())
                || !key.tenant().equals(state.getTenantId()) || !state.isOwnedBy(session.getUser())
                || state.getSql() == null) {
            throw new IllegalStateException("External registration requires its exact original DDL admission");
        }
        if (!(parser.parse(state.getSql()) instanceof ExternalTableStatement statement)
                || !statement.tableName().parts().equals(List.of(catalog.name(), key.table().schema(),
                        key.table().table()))) {
            throw new IllegalArgumentException("External registration differs from its original table statement");
        }
        var anchor = state.journalGrant();
        long deadline = Math.min(anchor.expiresAt().toEpochMilli(),
                state.getCreatedAt().plus(timeout).toEpochMilli());
        Runnable local = () -> requireLocal(authority, state, anchor, deadline);
        Runnable current = () -> {
            local.run();
            if (!dependencies.currentExecution().test(anchor)) {
                throw new IllegalStateException("Original external registration lost its durable execution owner");
            }
            dependencies.currentCatalog().accept(catalog, key.tenant());
        };
        current.run();
        return new Original(anchor, statement, deadline, current, local);
    }

    /** Couples an already authorized SELECT to its actual current durable query owner. */
    Runnable requireReadOwner(CatalogDescriptor catalog, ConnectorSession session, SourceTableKey key) {
        var authority = session.getQueryAuthority().orElseThrow();
        var state = dependencies.queries().apply(authority.queryId());
        if (state == null || !state.hasConnectorAuthority() || state.connectorAuthority() != authority
                || !state.hasJournalOwnership() || state.journalGrant() == null
                || !authority.queryId().equals(state.journalGrant().executionId())
                || !key.tenant().equals(state.getTenantId()) || !state.isOwnedBy(session.getUser())
                || state.getSql() == null || !ordinaryRead(parser.parse(state.getSql()))) {
            throw new SecurityException("External Iceberg requires the original durable SELECT");
        }
        var anchor = state.journalGrant();
        long deadline = Math.min(anchor.expiresAt().toEpochMilli(),
                state.getCreatedAt().plus(timeout).toEpochMilli());
        Runnable current = () -> {
            requireLocal(authority, state, anchor, deadline);
            if (!dependencies.currentExecution().test(anchor)) {
                throw new IllegalStateException("Original external SELECT lost its execution owner");
            }
            dependencies.currentCatalog().accept(catalog, key.tenant());
        };
        current.run();
        return current;
    }

    /** Resolve only the original protected relation from the live QueryManager query. */
    QualifiedTableName requireIssuedReadTable(ExecutionAnchor anchor, String tenant, String principal,
            String catalog, String source, long snapshot, String registrationSha256) {
        var state = dependencies.queries().apply(anchor.executionId());
        if (state == null || state.getSql() == null || !ordinaryRead(parser.parse(state.getSql()))
                || !dependencies.currentExecution().test(anchor)) {
            throw new SecurityException("External Iceberg issuance requires the original durable SELECT");
        }
        var table = state.requireIssuedExternalTable(anchor, tenant, principal, catalog, source,
                snapshot, registrationSha256);
        if (dependencies.queries().apply(anchor.executionId()) != state) {
            throw new SecurityException("Original external Iceberg query owner changed");
        }
        return table;
    }

    private static boolean ordinaryRead(org.pangrova.parser.api.ast.Statement statement) {
        return statement instanceof org.pangrova.parser.api.ast.Query
                || statement instanceof org.pangrova.parser.api.ast.SetQuery
                || statement instanceof org.pangrova.parser.api.ast.CteQuery cte
                        && !cte.recursive() && ordinaryRead(cte.body());
    }

    private void requireLocal(ConnectorQueryAuthority authority, QueryStateMachine state, ExecutionAnchor admitted,
            long deadline) {
        var anchor = state.journalGrant();
        if (dependencies.queries().apply(authority.queryId()) != state || state.isTerminal()
                || authority.isClosed() || !state.hasJournalOwnership() || anchor == null
                || !anchor.executionId().equals(admitted.executionId())
                || !anchor.ownerId().equals(admitted.ownerId())
                || !anchor.ownerIncarnation().equals(admitted.ownerIncarnation())
                || anchor.fencingToken() != admitted.fencingToken()
                || clock.millis() >= deadline || !anchor.expiresAt().isAfter(clock.instant())) {
            throw new IllegalStateException("Original external registration query is no longer current");
        }
    }

    record Original(ExecutionAnchor anchor, ExternalTableStatement statement, long deadline,
            Runnable requireCurrent, Runnable requireLocal) {
        void requireRegister(String metadataUri, long version) {
            if (!(statement instanceof ExternalTableStatement.Register register)
                    || !register.location().equals(metadataUri) || register.version() != version) {
                throw new IllegalStateException("External observation differs from its original REGISTER statement");
            }
        }

        void requireUnregister() {
            if (!(statement instanceof ExternalTableStatement.Unregister)) {
                throw new IllegalStateException(
                        "External reference retirement requires its original UNREGISTER statement");
            }
        }
    }
}
