package org.pangrova.testing.integration.catalog;

import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.session.JournalSessionPayload;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.server.coordinator.bootstrap.PaimonAuthoritativeCatalogFactory;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Real admitted query, original durable Coordinator statement and ordinary issued operation owner. */
final class PaimonInitialRegistrationFixture implements AutoCloseable {
    private final JdbcExecutionAnchorStore anchors;
    private final JdbcQueryStateJournal journal;
    private final CoordinatorTaskTracker tracker = new CoordinatorTaskTracker();
    private final QueryStateMachine state;
    private final QuerySession session;
    private final ExecutionAnchor anchor;
    private boolean abandoned;

    PaimonInitialRegistrationFixture(DataSource db, String tenant, String sql, boolean reserved) {
        String queryId = UUID.randomUUID().toString();
        var actor = new UserIdentity("alice", Set.of(), Map.of(), Instant.now());
        anchors = new JdbcExecutionAnchorStore(db);
        anchor = anchors.tryAcquire(queryId, "node", UUID.randomUUID().toString(), Duration.ofMinutes(2)).orElseThrow();
        journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 16, 24, 1024));
        state = new QueryStateMachine(false, actor.principal());
        state.setTenantId(tenant);
        state.bindJournalGrant(anchor);
        state.bindSql(sql);
        var authority = state.bindConnectorAuthority(tracker.openQueryIssuance(queryId));
        session = new QuerySession(queryId, Map.of("catalog", "lake", "schema", "db"), actor, tenant,
                Optional.of(authority), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        journal.appendFencedAdmissionSync(new QueryStateEvent(
                JournalEventContext.create(System.currentTimeMillis(), anchor.ownerId()), queryId,
                sql, JournalSessionPayload.encode(session), QueryState.QUEUED.name()), anchor);
        state.retainJournalOwnership();
        assertThat(journal.latestQueryStateForPrincipal(queryId, actor.principal())).contains("QUEUED");
        assertThat(journal.latestQueryStateForPrincipal(queryId, "different-principal")).isEmpty();
        if (reserved) assertThat(journal.reserveCoordinatorStatement(anchor)).isTrue();
    }

    static void grantCreate(DataSource db) {
        new JdbcGrantStore(db).addGrant(PrivilegeGrant.of(
                "writer", Privilege.CREATE_TABLE, "TABLE", "lake", "db", "docs", null));
    }

    StatementExecutionContext context() {
        return new StatementExecutionContext(state, session.queryId(), session);
    }

    static PaimonAuthoritativeCatalogFactory.Created create(DataSource db,
            PaimonAuthoritativeCatalogFactory.Catalog catalog, String tenant, String sql) {
        try (var statement = new PaimonInitialRegistrationFixture(db, tenant, sql, true)) {
            return catalog.create(statement.context());
        }
    }

    /** Only the fixture can model a changed local observation of the immutable admitted statement. */
    void observeDifferentSql(String sql) {
        state.bindSql(sql);
    }

    /** Drains the test Coordinator and retains its real pending durable write for the original redo owner. */
    void abandonPendingWrite() {
        state.tryTransition(QueryState.CANCELLED);
        tracker.sealQueryIssuance(session.queryId());
        state.connectorAuthority().cleanupMetadata().requireSuccess();
        tracker.retireQueryIssuance(session.queryId());
        assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isFalse();
        abandoned = true;
        journal.close();
    }

    @Override
    public void close() {
        if (abandoned) return;
        try {
            state.tryTransition(QueryState.CANCELLED);
            tracker.sealQueryIssuance(session.queryId());
            state.connectorAuthority().cleanupMetadata().requireSuccess();
            tracker.retireQueryIssuance(session.queryId());
            journal.appendOwnedTerminalSync(new QueryStateEvent(
                    JournalEventContext.create(System.currentTimeMillis(), anchor.ownerId()), session.queryId(),
                    null, null, QueryState.CANCELLED.name()), anchor);
            assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isTrue();
        } finally {
            journal.close();
        }
    }
}
