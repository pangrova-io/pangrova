package org.pangrova.server.coordinator.http.endpoint;

import org.junit.jupiter.api.Test;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.SqlSessionOpenRequest;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.coordinator.query.QueryManagerCollaborators;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.session.JdbcSqlSessionStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.submission.AsyncSubmitConfig;
import org.pangrova.query.lifecycle.QueryDispatchOutcome;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.query.runtime.QueryManagerContext;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.tenant.QuotaChecker;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.server.coordinator.http.request.QueryRequestFingerprint;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.constants.TestObservability;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Actual independently owned JDBC journals, query fences, HTTP clients and a durable SET task. */
class SqlSessionDurableQueryIntegrationTest extends ContainerTestBase {
    private static final String SELECT = "SELECT 1";
    private static final String SET = "SET 'schema' = 'final_schema'";
    private static final String READ_KEY = "durable-selected-read";
    private static final String SET_KEY = "durable-selected-set";

    @Test
    void concurrentCoordinatorsRetainOneAcceptanceAndRecoverExactSessionMutation() throws Exception {
        verify(MigratedPostgres.create());
    }

    static void verify(DataSource source) throws Exception {
        var tenantStore = new JdbcTenantStore(source);
        String tenantId = "durable-session-tenant-" + UUID.randomUUID();
        String principal = "durable-session-principal-" + UUID.randomUUID();
        tenantStore.createTenant(new Tenant(tenantId, "durable selected fixture", TenantStatus.ACTIVE,
                new ResourceQuota(1024L * 1024 * 1024, 10, 10, 60_000, 1_000_000, 100, 100_000_000, 1_000_000),
                List.of(), List.of(), null, Map.of(), Instant.EPOCH, principal));
        tenantStore.addUserToTenant(tenantId, principal, TenantRole.MEMBER);
        var owner = new SqlSessionState.Owner(tenantId, principal);
        var callers = Executors.newFixedThreadPool(2);
        String signingKey = UUID.randomUUID().toString() + UUID.randomUUID();
        try (var first = new OwnerFixture(source, tenantStore, principal, "first", signingKey);
             var second = new OwnerFixture(source, tenantStore, principal, "second", signingKey)) {
            var opened = first.client.openSqlSession(
                    new SqlSessionOpenRequest(Map.of("catalog", "warehouse", "schema", "initial"), 300_000),
                    "durable-open");
            first.pauseDispatch();
            second.pauseDispatch();
            // Both selections freeze before either can commit acceptance; both real PG
            // candidate anchors must reach the shared journal, whose unique acceptance chooses one.
            var race = new CyclicBarrier(2);
            first.execution.admissionGate.set(race);
            second.execution.admissionGate.set(race);
            var left = callers.submit(() -> first.client.submitSessionQuery(
                    SELECT, Map.of("timezone", "UTC"), opened.selection(), READ_KEY));
            var right = callers.submit(() -> second.client.submitSessionQuery(
                    SELECT, Map.of("timezone", "UTC"), opened.selection(), READ_KEY));
            var accepted = left.get(15, TimeUnit.SECONDS);
            assertThat(right.get(15, TimeUnit.SECONDS)).isEqualTo(accepted);
            assertThat(first.execution.candidates).hasSize(1);
            assertThat(second.execution.candidates).hasSize(1);
            var readOwner = accepted.ownerEndpoint().coordinatorId().equals(first.id) ? first : second;
            var setOwner = readOwner == first ? second : first;
            assertThat(accepted.ownerEndpoint().coordinatorId()).isEqualTo(readOwner.id);
            assertThat(accepted.ownerEndpoint().incarnation()).isEqualTo(readOwner.incarnation);
            assertThat(readOwner.execution.candidates).containsExactly(accepted.queryId());
            var lostId = setOwner.execution.candidates.iterator().next();
            assertThat(lostId).isNotEqualTo(accepted.queryId());
            assertThat(setOwner.anchors.isQueryRetired(lostId)).isTrue();
            assertThat(setOwner.journal.latestQueryEvent(lostId)).isEmpty();
            assertThat(readOwner.execution.observed).isEmpty();
            assertThat(setOwner.execution.observed).isEmpty();
            assertThat(setOwner.anchors.isQueryRetired(accepted.queryId())).isFalse();
            var queued = setOwner.journal.latestQueryEvent(accepted.queryId()).orElseThrow();
            var payload = JsonMapperFactory.create().readTree(queued.sessionJson());
            assertThat(payload.path("tenantId").asText()).isEqualTo(tenantId);
            assertThat(payload.path("principal").asText()).isEqualTo(principal);
            assertThat(payload.path("sqlSession").path("sessionId").asText()).isEqualTo(opened.sessionId().toString());
            assertThat(payload.path("sqlSession").path("revision").asLong()).isZero();
            assertThat(payload.path("sqlSession").path("effectiveProperties").path("schema").asText())
                    .isEqualTo("initial");
            assertThat(payload.path("sqlSession").path("effectiveProperties").path("timezone").asText()).isEqualTo("UTC");
            var pending = setOwner.http.recover(accepted.queryId(), accepted.ownerEndpoint().routeTicket());
            assertThat(pending.statusCode()).isEqualTo(503);
            assertThat(pending.body()).contains("QUERY_RECOVERY_PENDING");

            // Execute SET on the other Coordinator while the accepted read remains queued.
            setOwner.resumeDispatch();
            var assignment = setOwner.client.submitSessionQuery(SET, Map.of(), opened.selection(), SET_KEY);
            await().atMost(Duration.ofSeconds(8)).until(() -> setOwner.anchors.isQueryRetired(assignment.queryId()));
            assertThat(setOwner.execution.observed).containsOnlyKeys(assignment.queryId());
            var mutation = setOwner.client.getSqlSessionReceipt(opened.sessionId(), UUID.fromString(assignment.queryId()));
            assertThat(mutation.revision()).isEqualTo(1);
            assertThat(mutation.properties()).containsEntry("schema", "final_schema");
            assertThat(readOwner.client.getSqlSession(opened.sessionId())).isEqualTo(mutation);
            assertThat(setOwner.client.submitSessionQuery(SELECT, Map.of("timezone", "UTC"),
                    opened.selection(), READ_KEY)).isEqualTo(accepted);
            assertThatThrownBy(() -> readOwner.client.submitSessionQuery(SELECT, Map.of("timezone", "UTC"),
                    mutation.selection(), READ_KEY)).isInstanceOf(PangrovaClientException.class);
            assertThatThrownBy(() -> setOwner.client.submitSessionQuery(SELECT, Map.of(),
                    opened.selection(), "new-stale")).isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("SESSION_REVISION_CONFLICT"));

            readOwner.resumeDispatch();
            await().atMost(Duration.ofSeconds(8)).until(() -> readOwner.anchors.isQueryRetired(accepted.queryId()));
            assertThat(readOwner.execution.observed).containsOnlyKeys(accepted.queryId());
            var frozen = readOwner.execution.observed.get(accepted.queryId());
            assertThat(frozen.sqlSessionAdmission().orElseThrow().state().selection().revision()).isZero();
            assertThat(frozen.sessionProperties()).containsAllEntriesOf(
                    Map.of("catalog", "warehouse", "schema", "initial", "timezone", "UTC"));
            assertSingleAcceptance(source, principal, READ_KEY, accepted.queryId());
            assertSingleAcceptance(source, principal, SET_KEY, assignment.queryId());
            assertThat(setOwner.manager.getHistoricalQueryState(accepted.queryId(), principal, null))
                    .contains(QueryState.FINISHED);
            assertRecovered(setOwner, accepted);

            // Stop the original SET owner and its JDBC journal; the surviving owner has
            // no local execution state for that query but can replay the durable acceptance.
            setOwner.close();
            assertThat(readOwner.manager.getStateMachine(assignment.queryId())).isNull();
            assertRecovered(readOwner, assignment);
            assertThat(readOwner.client.submitSessionQuery(SET, Map.of(), opened.selection(), SET_KEY))
                    .isEqualTo(assignment);
            assertThat(readOwner.execution.observed).containsOnlyKeys(accepted.queryId());
            readOwner.client.closeSqlSession(opened.sessionId());
            assertThat(readOwner.client.getSqlSessionReceipt(opened.sessionId(), UUID.fromString(assignment.queryId())))
                    .isEqualTo(mutation);
            assertThat(readOwner.client.submitSessionQuery(SET, Map.of(), opened.selection(), SET_KEY))
                    .isEqualTo(assignment);
            assertThat(readOwner.anchors.isQueryRetired(assignment.queryId())).isTrue();
            assertThat(readOwner.anchors.isQueryRetired(lostId)).isTrue();
            assertThat(readOwner.execution.observed).containsOnlyKeys(accepted.queryId());
        } finally {
            callers.shutdownNow();
            assertThat(callers.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static void assertRecovered(OwnerFixture observer, SubmitQueryResponse accepted) throws Exception {
        var response = observer.http.recover(accepted.queryId(), accepted.ownerEndpoint().routeTicket());
        assertThat(response.statusCode()).isEqualTo(200);
        var status = JsonMapperFactory.create().readValue(response.body(), QueryStatusResponse.class);
        assertThat(status.queryId()).isEqualTo(accepted.queryId());
        assertThat(status.state()).isEqualTo("FINISHED");
        assertThat(status.recovered()).isTrue();
        // A retired owner cannot restore a live stream from its acceptance receipt.
        assertThat(status.resultDisposition()).isEqualTo(ResultDisposition.UNAVAILABLE);
        assertThat(status.resultEndpoint()).isNull();
    }

    private static void assertSingleAcceptance(DataSource source, String principal, String key, String queryId)
            throws Exception {
        try (var connection = source.getConnection();
             var statement = connection.prepareStatement("""
                     SELECT query_id FROM query_state_journal
                     WHERE principal = ? AND idempotency_key_digest = ? AND state = 'QUEUED'
                     """)) {
            statement.setString(1, principal);
            statement.setString(2, QueryRequestFingerprint.keyDigest(key));
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo(queryId);
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static final class OwnerFixture implements AutoCloseable {
        private final String id;
        private final String incarnation = "boot-" + UUID.randomUUID();
        private final ExecutorService executor = Executors.newSingleThreadExecutor();
        private final ScheduledExecutorService deadlines = Executors.newSingleThreadScheduledExecutor();
        private final CountDownLatch dispatchRelease = new CountDownLatch(1);
        private final JdbcExecutionAnchorStore anchors;
        private final JdbcQueryStateJournal journal;
        private final DurableExecution execution;
        private final QueryManager manager;
        private final QueryPeerRouting peers;
        private final SqlSessionResourceIntegrationTest.HttpFixture http;
        private final PangrovaRestClient client;
        private boolean closed;

        private OwnerFixture(DataSource source, JdbcTenantStore tenants, String principal, String label, String key)
                throws Exception {
            id = label + "-" + UUID.randomUUID();
            anchors = new JdbcExecutionAnchorStore(source);
            journal = new JdbcQueryStateJournal(source, new StateJournalConfig("JDBC", null, 10, 32, 24, 4096));
            QueryPeerRouting openedPeers = null;
            SqlSessionResourceIntegrationTest.HttpFixture openedHttp = null;
            PangrovaRestClient openedClient = null;
            try {
                var sessions = new JdbcSqlSessionStore(source);
                execution = new DurableExecution(sessions, anchors, journal, id, incarnation);
                var audit = new SqlSessionSelectedQueryIntegrationTest.FixtureAudit();
                manager = new QueryManager(new QueryManagerContext(execution, TestObservability.TRACING, null,
                        QueryManagerCollaborators.tenant(new TenantResolver(tenants), new QuotaChecker()),
                        QueryManagerCollaborators.admission(null, null), audit,
                        QueryManagerCollaborators.journal(journal, audit), null,
                        AsyncSubmitConfig.defaultEnabled(), executor, deadlines,
                        new OtelExecutionTraceContextFactory(), sessions));
                manager.setLocalCoordinatorId(id);
                manager.enableDurableTenantCapacity();
                openedPeers = new QueryPeerRouting(key);
                openedHttp = new SqlSessionResourceIntegrationTest.HttpFixture(
                        source, principal, manager, id, incarnation, openedPeers);
                openedClient = PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                        .coordinatorPort(openedHttp.port())
                        .authentication(ClientAuthentication.bearer(SqlSessionResourceIntegrationTest.TOKEN)).build();
            } catch (Exception | Error failure) {
                if (openedClient != null) ResourceCloser.closeOnFailure(failure, openedClient);
                if (openedHttp != null) ResourceCloser.closeOnFailure(failure, openedHttp);
                if (openedPeers != null) ResourceCloser.closeOnFailure(failure, openedPeers);
                ResourceCloser.closeAll(failure, executor::shutdownNow, deadlines::shutdownNow, journal::close);
                throw failure;
            }
            peers = openedPeers;
            http = openedHttp;
            client = openedClient;
        }

        private void pauseDispatch() throws InterruptedException {
            var paused = new CountDownLatch(1);
            executor.submit(() -> {
                paused.countDown();
                return dispatchRelease.await(20, TimeUnit.SECONDS);
            });
            assertThat(paused.await(5, TimeUnit.SECONDS)).isTrue();
        }

        private void resumeDispatch() { dispatchRelease.countDown(); }

        @Override
        public void close() throws Exception {
            if (closed) return;
            closed = true;
            resumeDispatch();
            try {
                assertThat(manager.awaitAllQueries(10_000)).isTrue();
            } finally {
                try (journal; peers; http; client) {
                    executor.shutdownNow();
                    deadlines.shutdownNow();
                    assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
                    assertThat(deadlines.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
                }
            }
        }
    }

    /** The SELECT's result endpoint is a fixture, not a Native or Arrow claim. Every grant and journal is real PG. */
    private static final class DurableExecution extends SqlSessionSelectedQueryIntegrationTest.FixtureExecution {
        private final JdbcExecutionAnchorStore anchors;
        private final JdbcQueryStateJournal journal;
        private final String id;
        private final String incarnation;
        private final Set<String> candidates = ConcurrentHashMap.newKeySet();
        private final Map<String, ExecutionAnchor> grants = new ConcurrentHashMap<>();
        private final AtomicReference<CyclicBarrier> admissionGate = new AtomicReference<>();

        private DurableExecution(JdbcSqlSessionStore sessions, JdbcExecutionAnchorStore anchors,
                JdbcQueryStateJournal journal, String id, String incarnation) {
            super(sessions);
            this.anchors = anchors;
            this.journal = journal;
            this.id = id;
            this.incarnation = incarnation;
        }

        @Override
        public Ownership acquireQueryOwnership(String queryId, String tenantId) {
            return retain(queryId, anchors.tryAcquireQuery(queryId, id, incarnation, Duration.ofMinutes(1), tenantId));
        }

        @Override
        public Ownership acquireLimitedQueryOwnership(String queryId, String tenantId, int quota) {
            var gate = admissionGate.getAndSet(null);
            if (gate != null) {
                try {
                    gate.await(8, TimeUnit.SECONDS);
                } catch (Exception failure) {
                    throw new IllegalStateException("Concurrent admission fixture failed", failure);
                }
            }
            return retain(queryId, anchors.tryAcquireLimitedQuery(
                    queryId, id, incarnation, Duration.ofMinutes(1), tenantId, quota));
        }

        private Ownership retain(String queryId, Optional<ExecutionAnchorStore.QueryAcquisition> acquired) {
            if (acquired.isEmpty()) return new Ownership(false, OptionalLong.empty());
            var grant = acquired.orElseThrow();
            candidates.add(queryId);
            grants.put(queryId, grant.anchor());
            return new Ownership(true, grant.publicationRevision(), grant.anchor());
        }

        @Override
        public void releaseQueryOwnership(String queryId) {
            var grant = grants.remove(queryId);
            if (grant != null) assertThat(anchors.release(grant)).isTrue();
        }

        @Override
        public boolean releaseIssuedQueryOwnership(ExecutionAnchor grant,
                Optional<Predicate<ExecutionAnchor>> durableRetirement) {
            boolean retired = durableRetirement.map(retire -> retire.test(grant))
                    .orElseGet(() -> anchors.releaseLocallyDrainedQuery(grant));
            if (retired) grants.remove(grant.executionId(), grant);
            return retired;
        }

        @Override
        public boolean isQueryRetired(String queryId) { return anchors.isQueryRetired(queryId); }

        @Override
        public CompletionStage<QueryDispatchOutcome> dispatchAsync(
                QueryStateMachine state, String sql, QuerySession session) {
            if (SET.equals(sql)) {
                // Actual Coordinator statement reservation precedes the real SET adapter.
                assertThat(journal.reserveCoordinatorStatement(state.journalGrant())).isTrue();
            }
            return super.dispatchAsync(state, sql, session);
        }
    }
}
