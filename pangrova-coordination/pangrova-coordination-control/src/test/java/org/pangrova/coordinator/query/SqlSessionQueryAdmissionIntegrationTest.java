package org.pangrova.coordinator.query;

import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.query.execution.dispatch.task.SetSessionTask;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.coordinator.testinfra.QueryManagerTestContexts;
import org.pangrova.testing.testkit.constants.TestObservability;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.SetSessionStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.persistence.query.postgresql.session.JdbcSqlSessionStore;
import org.pangrova.query.api.exception.IdempotencyConflictException;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.submission.AsyncSubmitConfig;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.lifecycle.TenantAdmissionPort.VerifiedTenant;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.query.runtime.QueryManagerContext;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ResolvedTenantContext;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.execution.task.DispatchResult;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class SqlSessionQueryAdmissionIntegrationTest extends ContainerTestBase {
    private static final SqlSessionState.Owner OWNER = new SqlSessionState.Owner("tenant-session", "alice");
    private static final String READ_SQL = "SELECT 1";
    private static final String SET_SQL = "SET 'schema' = 'final_schema'";

    @Test
    void acceptedQueryRetainsExactFrozenPropertiesAndSetUsesAcceptedQueryIdentity() throws Exception {
        verify(MigratedPostgres.create());
    }

    static void verify(DataSource source) throws Exception {
        var store = new JdbcSqlSessionStore(source);
        var opened = store.open(OWNER, Map.of("catalog", "warehouse", "schema", "sales"),
                Duration.ofMinutes(5));
        var executor = Executors.newSingleThreadExecutor();
        var paused = new CountDownLatch(1);
        var busy = new CountDownLatch(1);
        var observed = new AtomicReference<QuerySession>();
        var setResult = new AtomicReference<StatementResult>();
        var executed = new AtomicInteger();
        var dispatcher = new QueryDispatcher(QueryManagerAsyncSubmitTest.SlowQueryDispatcher.buildMinimalContext(),
                null, null) {
            @Override
            public CompletionStage<DispatchResult> executeAsync(QueryStateMachine state, String sql,
                    QuerySession session) {
                executed.incrementAndGet();
                state.tryTransition(QueryState.PLANNING);
                if (READ_SQL.equals(sql)) {
                    observed.set(session);
                } else if (SET_SQL.equals(sql)) {
                    var ast = (SetSessionStatement) new AntlrSqlParser().parse(sql);
                    var context = new StatementExecutionContext(state, session.queryId(), session);
                    setResult.set(new SetSessionTask(store).execute(ast, context));
                } else {
                    throw new AssertionError("Unexpected test statement");
                }
                var endpoint = new ResultEndpoint("localhost", 9090, "ticket-" + session.queryId(), "grpc");
                state.setResultEndpoint(endpoint);
                state.tryTransition(QueryState.SCHEDULING);
                state.tryTransition(QueryState.RUNNING);
                state.tryTransition(QueryState.FINISHING);
                state.tryTransition(QueryState.FINISHED);
                return CompletableFuture.completedFuture(new DispatchResult(
                        "localhost", "task-" + session.queryId(), endpoint));
            }
        };
        var journal = new InMemoryQueryStateJournal();
        var baseline = QueryManagerTestContexts.minimalAsync(dispatcher, TestObservability.TRACING,
                AsyncSubmitConfig.defaultEnabled(), executor, journal);
        var tenant = new Tenant(OWNER.tenantId(), "SQL session fixture", TenantStatus.ACTIVE,
                new ResourceQuota(0, 10, 10, 0, 0, 0, 0, 0), List.of(), List.of(), null, Map.of(),
                Instant.EPOCH, "fixture");
        var manager = new QueryManager(new QueryManagerContext(baseline.queryDispatcher(),
                baseline.tracingProvider(), baseline.metricsProvider(),
                (actor, usage) -> {
                    assertThat(actor.principal()).isEqualTo(OWNER.principal());
                    return VerifiedTenant.resolved(new ResolvedTenantContext(tenant, TenantRole.MEMBER), () -> {});
                }, baseline.admission(), baseline.audit(), baseline.journal(), baseline.eventDispatcher(),
                baseline.asyncSubmitConfig(), baseline.asyncExecutor(), baseline.submitDeadlines(),
                baseline.traceContexts(), store));

        try {
            executor.submit(() -> {
                busy.countDown();
                return paused.await(10, TimeUnit.SECONDS);
            });
            assertThat(busy.await(5, TimeUnit.SECONDS)).isTrue();
            var request = acceptance("a");
            var receipt = manager.submitSessionQueryAsync("session-read", READ_SQL,
                    session("session-read"), request, opened.selection(), java.util.Optional.empty())
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
            var journaled = journal.latestQueryEvent("session-read").orElseThrow().sessionJson();
            assertThat(journaled).contains("\"sqlSession\"", "\"revision\":0", "\"schema\":\"sales\"",
                    "\"timezone\":\"UTC\"");
            var advanced = store.set(OWNER,
                    new SqlSessionState.Mutation("separate-accepted-set", opened.selection(), "schema", "analytics"));
            paused.countDown();
            await().atMost(Duration.ofSeconds(5)).until(() -> observed.get() != null);
            var frozen = observed.get();
            assertThat(frozen.sessionProperties()).containsAllEntriesOf(
                    Map.of("catalog", "warehouse", "schema", "sales", "timezone", "UTC"));
            assertThat(frozen.sqlSessionAdmission().orElseThrow().state()).isEqualTo(opened);
            await().atMost(Duration.ofSeconds(5)).until(() ->
                    manager.getStateMachine("session-read").status().drained());
            assertThatThrownBy(() -> frozen.withSessionProperties(Map.of("schema", "changed")))
                    .isInstanceOf(IllegalStateException.class);

            // A matching retained query can replay even though its original SQL session revision is stale.
            var repeat = manager.submitSessionQueryAsync("session-retry", READ_SQL,
                    session("session-retry"), request, opened.selection(), java.util.Optional.empty())
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertThat(repeat).isEqualTo(receipt);
            assertThat(executed).hasValue(1);
            assertThatThrownBy(() -> manager.submitSessionQueryAsync("changed-retry", READ_SQL,
                    session("changed-retry"), request, advanced.selection(), java.util.Optional.empty()))
                    .isInstanceOf(IdempotencyConflictException.class);
            assertThatThrownBy(() -> manager.submitSessionQueryAsync("stale-new", READ_SQL,
                    session("stale-new"), acceptance("b"), opened.selection(), java.util.Optional.empty()))
                    .isInstanceOfSatisfying(SqlSessionException.class, failure ->
                            assertThat(failure.reason()).isEqualTo(SqlSessionFailureReason.REVISION_CONFLICT));

            var statelessContext = new StatementExecutionContext(null, "stateless", session("stateless"));
            assertThatThrownBy(() -> new SetSessionTask().execute((SetSessionStatement)
                    new AntlrSqlParser().parse(SET_SQL), statelessContext))
                    .hasMessageContaining("Server-side SET is unsupported");
            assertThat(org.pangrova.query.statement.StatementClassifier.requiresLeaderRouting(
                    new AntlrSqlParser().parse(SET_SQL))).isFalse();
            var setReceipt = manager.submitSessionQueryAsync("session-set", SET_SQL,
                    session("session-set"), acceptance("c"), advanced.selection(), java.util.Optional.empty())
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertThat(setReceipt.queryId()).isEqualTo("session-set");
            await().atMost(Duration.ofSeconds(5)).until(() -> setResult.get() != null);
            assertThat(setResult.get().category()).isEqualTo(org.pangrova.query.api.enums.StatementCategory.SESSION);
            var current = new SqlSessionState.Selection(opened.selection().sessionId(), 2);
            assertThat(store.current(OWNER, current).properties()).containsEntry("schema", "final_schema");
            await().atMost(Duration.ofSeconds(5)).until(() ->
                    manager.getStateMachine("session-set").status().drained());
            assertThat(store.set(OWNER, new SqlSessionState.Mutation("session-set", advanced.selection(),
                    "schema", "final_schema")).selection()).isEqualTo(current);
        } finally {
            paused.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static QueryAcceptanceRequest acceptance(String digit) {
        return new QueryAcceptanceRequest(OWNER.principal(), digit.repeat(64), "d".repeat(64));
    }

    private static QuerySession session(String queryId) {
        return new QuerySession(queryId, Map.of("timezone", "UTC"),
                new UserIdentity(OWNER.principal(), Set.of(), Map.of(), Instant.EPOCH), null,
                Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }
}
