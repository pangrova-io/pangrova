package org.pangrova.server.coordinator.http.endpoint;

import org.junit.jupiter.api.Test;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.query.SqlSessionOpenRequest;
import org.pangrova.common.client.query.SqlSessionSelection;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.coordinator.query.QueryManagerCollaborators;
import org.pangrova.coordinator.query.execution.dispatch.task.SetSessionTask;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.SetSessionStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.persistence.query.postgresql.session.JdbcSqlSessionStore;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.query.api.lifecycle.QueryOperation;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.submission.AsyncSubmitConfig;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.lifecycle.QueryAuditPort;
import org.pangrova.query.lifecycle.QueryDispatchOutcome;
import org.pangrova.query.lifecycle.QueryExecutionPort;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.query.runtime.QueryManagerContext;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.tenant.QuotaChecker;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.constants.TestObservability;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Real HTTP client -> QueryResource -> QueryManager -> durable session admission and SET adapter. */
class SqlSessionSelectedQueryIntegrationTest extends ContainerTestBase {
    private static final String SELECT = "SELECT 1";
    private static final String SET = "SET 'schema' = 'team''s_sales'";

    @Test
    void exactSelectedQueriesFreezePropertiesAndRecoverAssignmentThroughHttp() throws Exception {
        verify(MigratedPostgres.create(), ignored -> {});
    }

    static void verify(DataSource source, Consumer<String> extraClient) throws Exception {
        var tenantStore = new JdbcTenantStore(source);
        String tenantId = "selected-tenant-" + UUID.randomUUID();
        String principal = "selected-principal-" + UUID.randomUUID();
        tenantStore.createTenant(new Tenant(tenantId, "selected SQL fixture", TenantStatus.ACTIVE,
                new ResourceQuota(1024L * 1024 * 1024, 10, 10, 60_000, 1_000_000, 100, 100_000_000, 1_000_000), List.of(), List.of(), null, Map.of(),
                Instant.EPOCH, principal));
        tenantStore.addUserToTenant(tenantId, principal, TenantRole.MEMBER);
        var owner = new SqlSessionState.Owner(tenantId, principal);
        var store = new JdbcSqlSessionStore(source);
        var executor = Executors.newSingleThreadExecutor();
        var deadlines = Executors.newSingleThreadScheduledExecutor();
        var journal = new InMemoryQueryStateJournal();
        var dispatcher = new FixtureExecution(store);
        var audit = new FixtureAudit();
        var manager = new QueryManager(new QueryManagerContext(dispatcher, TestObservability.TRACING, null,
                QueryManagerCollaborators.tenant(new TenantResolver(tenantStore), new QuotaChecker()),
                QueryManagerCollaborators.admission(null, null), audit,
                QueryManagerCollaborators.journal(journal, audit), null,
                AsyncSubmitConfig.defaultEnabled(), executor, deadlines,
                new OtelExecutionTraceContextFactory(), store));
        var busy = new CountDownLatch(1);
        var pause = new CountDownLatch(1);
        try (var http = new SqlSessionResourceIntegrationTest.HttpFixture(source, principal, manager);
             var client = PangrovaRestClient.builder().coordinatorHost("127.0.0.1").coordinatorPort(http.port())
                     .authentication(ClientAuthentication.bearer(SqlSessionResourceIntegrationTest.TOKEN)).build()) {
            var openRequest = new SqlSessionOpenRequest(Map.of("catalog", "warehouse", "schema", "sales"), 300_000);
            var opened = client.openSqlSession(openRequest, "java-open");
            assertThat(client.openSqlSession(openRequest, "java-open")).isEqualTo(opened);
            executor.submit(() -> {
                busy.countDown();
                return pause.await(10, TimeUnit.SECONDS);
            });
            assertThat(busy.await(5, TimeUnit.SECONDS)).isTrue();
            var submitted = client.submitSessionQuery(SELECT, Map.of("timezone", "UTC"),
                    opened.selection(), "java-read");
            assertThat(journal.latestQueryEvent(submitted.queryId()).orElseThrow().sessionJson())
                    .contains(opened.sessionId().toString(), "schema", "sales", "timezone", "UTC");
            var advanced = store.set(owner, new SqlSessionState.Mutation(UUID.randomUUID().toString(),
                    new SqlSessionState.Selection(opened.sessionId(), 0), "schema", "analytics"));
            pause.countDown();
            await().atMost(Duration.ofSeconds(5)).until(() -> dispatcher.observed.containsKey(submitted.queryId()));
            var frozen = dispatcher.observed.get(submitted.queryId());
            assertThat(frozen.sqlSessionAdmission()).isPresent();
            assertThat(frozen.sessionProperties()).containsAllEntriesOf(
                    Map.of("catalog", "warehouse", "schema", "sales", "timezone", "UTC"));
            awaitFinished(manager, submitted.queryId());
            assertThat(client.submitSessionQuery(SELECT, Map.of("timezone", "UTC"),
                    opened.selection(), "java-read")).isEqualTo(submitted);
            var current = new SqlSessionSelection(advanced.selection().sessionId(), advanced.selection().revision());
            assertThatThrownBy(() -> client.submitSessionQuery(SELECT, Map.of("timezone", "UTC"),
                    current, "java-read")).isInstanceOf(PangrovaClientException.class);
            assertThatThrownBy(() -> client.submitSessionQuery(SELECT, Map.of(), opened.selection(), "java-stale"))
                    .isInstanceOfSatisfying(PangrovaClientException.class, failure ->
                            assertThat(failure.errorCode()).isEqualTo("SQL_SESSION_REVISION_CONFLICT"));

            var invalid = client.beginSessionQuery("SET schema = NULL", Map.of(), current, "java-set-null");
            var invalidStatus = invalid.awaitStatus(QueryWaitTarget.TERMINAL, System.currentTimeMillis() + 5_000);
            assertThat(invalidStatus.state()).isEqualTo("FAILED");
            assertThat(invalidStatus.error().errorCode())
                    .isEqualTo(PangrovaErrorCode.VALIDATION_INVALID_ARGUMENT.getCode());
            assertThat(client.getSqlSession(opened.sessionId()).selection()).isEqualTo(current);
            assertThat(store.mutationReceipt(owner,
                    new SqlSessionState.ReceiptKey(opened.sessionId(), invalid.submission().queryId()))).isEmpty();

            var set = client.submitSessionQuery(SET, Map.of(), current, "java-set");
            await().atMost(Duration.ofSeconds(5)).until(() -> store.mutationReceipt(owner,
                    new SqlSessionState.ReceiptKey(opened.sessionId(), set.queryId())).isPresent());
            var assignment = client.getSqlSessionReceipt(opened.sessionId(), UUID.fromString(set.queryId()));
            assertThat(assignment.revision()).isEqualTo(2L);
            assertThat(assignment.properties()).containsEntry("schema", "team's_sales");
            assertThat(client.getSqlSession(opened.sessionId())).isEqualTo(assignment);
            awaitFinished(manager, set.queryId());
            assertThat(client.submitSessionQuery(SET, Map.of(), current, "java-set")).isEqualTo(set);

            // The existing stateless submission path remains independent and unselected.
            var stateless = client.submitQuery(SELECT, Map.of("schema", "legacy"));
            await().atMost(Duration.ofSeconds(5)).until(() -> dispatcher.observed.containsKey(stateless.queryId()));
            assertThat(dispatcher.observed.get(stateless.queryId()).sqlSessionAdmission()).isEmpty();
            awaitFinished(manager, stateless.queryId());
            client.closeSqlSession(opened.sessionId());
            assertThat(client.getSqlSessionReceipt(opened.sessionId(), UUID.fromString(set.queryId())))
                    .isEqualTo(assignment);
            extraClient.accept("http://127.0.0.1:" + http.port());
        } finally {
            pause.countDown();
            executor.shutdownNow();
            deadlines.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
            journal.close();
        }
    }

    private static void awaitFinished(QueryManager manager, String queryId) {
        await().atMost(Duration.ofSeconds(5)).until(() -> manager.getStateMachine(queryId).status().drained());
        assertThat(manager.getStateMachine(queryId).getState()).isEqualTo(QueryState.FINISHED);
    }

    /** No Native task is scheduled; the actual query lifetime and SQL SET task run on the admitted session. */
    static class FixtureExecution implements QueryExecutionPort {
        private final CoordinatorTaskTracker tracker = new CoordinatorTaskTracker();
        private final JdbcSqlSessionStore store;
        final Map<String, QuerySession> observed = new ConcurrentHashMap<>();

        FixtureExecution(JdbcSqlSessionStore store) { this.store = store; }

        @Override public QueryOperation enterQueryOperation(String queryId) { return tracker.enterQueryOperation(queryId); }
        @Override public QueryOperation enterQueryMetadataOperation(String queryId) {
            return tracker.enterQueryMetadataOperation(queryId);
        }
        @Override public QueryDispatchOutcome dispatch(QueryStateMachine state, String sql, QuerySession session) {
            return dispatchAsync(state, sql, session).toCompletableFuture().join();
        }
        @Override public CompletionStage<QueryDispatchOutcome> dispatchAsync(
                QueryStateMachine state, String sql, QuerySession session) {
            assertThat(state.tryTransition(QueryState.PLANNING)).isTrue();
            observed.put(session.queryId(), session);
            if (sql.startsWith("SET ")) {
                var ast = (SetSessionStatement) new AntlrSqlParser().parse(sql);
                new SetSessionTask(store).execute(ast, new StatementExecutionContext(state, session.queryId(), session));
            } else if (!SELECT.equals(sql)) {
                throw new AssertionError("Unexpected fixture SQL");
            }
            var endpoint = new ResultEndpoint("localhost", 9090, "fixture-" + session.queryId(), "grpc");
            state.setResultEndpoint(endpoint);
            assertThat(state.tryTransition(QueryState.SCHEDULING)).isTrue();
            assertThat(state.tryTransition(QueryState.RUNNING)).isTrue();
            assertThat(state.tryTransition(QueryState.FINISHING)).isTrue();
            assertThat(state.tryTransition(QueryState.FINISHED)).isTrue();
            return CompletableFuture.completedFuture(QueryDispatchOutcome.stream(endpoint));
        }
        @Override public List<String> removeColumnNames(String queryId) { return List.of("result"); }
        @Override public Ownership acquireQueryOwnership(String queryId, String tenantId) {
            return new Ownership(true, OptionalLong.empty());
        }
        @Override public void releaseQueryOwnership(String queryId) {}
        @Override public ConnectorMetadataScope bindConnectorAuthority(QueryStateMachine state, String queryId) {
            return state.bindConnectorAuthority(tracker.openQueryIssuance(queryId));
        }
        @Override public ConnectorQueryAuthority openQueryIssuance(String queryId) {
            return tracker.openQueryIssuance(queryId);
        }
        @Override public void retireQueryIssuance(String queryId) { tracker.retireQueryIssuance(queryId); }
        @Override public void retryPendingCancels() {}
        @Override public void addQueryDrainProgressListener(Consumer<String> listener) {
            tracker.addQueryDrainProgressListener(listener);
        }
        @Override public void cancelDispatchedTasks(String queryId) { tracker.sealQueryIssuance(queryId); }
        @Override public boolean tryCleanupQuery(String queryId, ExecutionAnchor grant) {
            return tracker.tryClaimQueryCleanup(queryId);
        }
        @Override public boolean tryCleanupUnadmittedQuery(String queryId) {
            return tracker.tryClaimQueryCleanup(queryId);
        }
    }

    static final class FixtureAudit implements QueryAuditPort {
        @Override public QueryLineageFact prepareSubmittedLineage(String id, String sql, QuerySession session,
                QueryStateMachine state) { return null; }
        @Override public void emitAuditSubmitted(String id, String sql, QuerySession session, QueryStateMachine state) {}
        @Override public void emitAuditCompleted(String id, QueryStateMachine state) {}
        @Override public void emitAuditFailed(String id, QueryStateMachine state, QueryFailure failure) {}
        @Override public void emitAuditCancelled(String id, QueryStateMachine state) {}
        @Override public void emitTableAccessedAudit(String id, String catalog, String schema,
                String table, QuerySession session) {}
        @Override public QueryLineageFact terminalFact(String id, QueryStateMachine state, QueryState target) {
            return null;
        }
        @Override public void persistTerminalLineage(String id, QueryStateMachine state) {}
    }
}
