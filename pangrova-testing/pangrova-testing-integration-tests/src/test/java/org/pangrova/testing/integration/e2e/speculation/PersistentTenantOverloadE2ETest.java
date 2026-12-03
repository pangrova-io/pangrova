package org.pangrova.testing.integration.e2e.speculation;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.common.client.enums.CancelOutcome;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.exception.PangrovaServerException;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.concurrency.ExecutorDrain;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.integration.e2e.SharedTestContainers;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.PostgresCommitWireFault;
import org.pangrova.transport.client.exception.TransportException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.awaitility.Awaitility.await;
import static org.pangrova.testing.integration.e2e.speculation.ProcessQueryResults.awaitResult;
import static org.pangrova.testing.integration.e2e.speculation.ProcessQueryResults.consumeAndDrain;

/** Offers fixed arrivals to a real tenant while its Native output owners hold admission slots. */
@E2ETest
@Tag("performance")
class PersistentTenantOverloadE2ETest extends ContainerTestBase {
    private static final Logger LOG = LoggerFactory.getLogger(PersistentTenantOverloadE2ETest.class);
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String TABLE = "spec_catalog.default.fixed_arrivals";
    private static final List<Workload> WORKLOADS = List.of(
            new Workload("constant", "SELECT CAST(42 AS BIGINT)", List.of(42L)),
            new Workload("point", "SELECT id FROM " + TABLE + " WHERE id = 5", List.of(5L)),
            new Workload("scan", "SELECT id FROM " + TABLE + " WHERE id >= 5 ORDER BY id", List.of(5L, 6L, 7L)),
            new Workload("count", "SELECT COUNT(*) FROM " + TABLE, List.of(8L)),
            new Workload("group", "SELECT COUNT(*) FROM " + TABLE + " GROUP BY shard ORDER BY shard",
                    List.of(4L, 4L)));

    @Test
    void observesQuotaRejectionThenReadsAndPhysicallyReleasesFixedArrivals() throws Exception {
        try (var processes = new IndependentLocalProcesses()) {
            try {
                runArrivals(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Process diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void resolvesTenantLimitsOnceAndChecksMembershipAgainOnTheNextSubmission() throws Exception {
        String membershipLookup = "SELECT t.*, m.role AS membership_role FROM tenants t "
                + "JOIN tenant_user_memberships m ON m.tenant_id=t.tenant_id WHERE m.user_principal=$1";
        String tenantLookup = "SELECT * FROM tenants WHERE tenant_id = $1";
        String placementLookup = "SELECT status, resource_pool FROM tenants WHERE tenant_id = $1";
        String lineageLookup = "SELECT payload::text FROM query_lineage_outbox WHERE event_id = $1";
        var collector = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        collector.createContext("/", exchange -> {
            try (exchange) {
                exchange.getRequestBody().transferTo(java.io.OutputStream.nullOutputStream());
                exchange.sendResponseHeaders(204, -1);
            }
        });
        collector.start();
        try (AutoCloseable stopCollector = () -> collector.stop(0);
                var processes = new IndependentLocalProcesses()) {
            processes.configureDurableLineage(URI.create("http://127.0.0.1:" + collector.getAddress().getPort()));
            processes.startCoordinatorAndFirstWorker();
            processes.enableMetadataStatementCounters();
            try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
                long initialMembership = processes.metadataStatementCalls(membershipLookup);
                long initialTenant = processes.metadataStatementCalls(tenantLookup);
                long initialPlacement = processes.metadataStatementCalls(placementLookup);
                long initialLineage = processes.metadataStatementCalls(lineageLookup);
                long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
                var query = client.beginQuery("SELECT CAST(42 AS BIGINT)", Map.of());
                consumeAndDrain(client, query, awaitResult(query, deadline), List.of(42L), deadline);
                assertThat(processes.activeTenantReservations()).isZero();
                long membershipReads = processes.metadataStatementCalls(membershipLookup) - initialMembership;
                long tenantReads = processes.metadataStatementCalls(tenantLookup) - initialTenant;
                long placementReads = processes.metadataStatementCalls(placementLookup) - initialPlacement;
                LOG.info("event=tenant_admission_reads membership={} tenantById={} placement={}",
                        membershipReads, tenantReads, placementReads);
                assertThat(membershipReads).as("authorization membership lookups").isOne();
                assertThat(tenantReads).as("full tenant reads for placement").isZero();
                assertThat(placementReads).as("current placement read for one cohort").isOne();
                assertThat(processes.metadataStatementCalls(lineageLookup) - initialLineage)
                        .as("duplicate durable lineage payload SELECTs").isZero();
                await("both durable lineage facts delivered")
                        .atMost(TIMEOUT).untilAsserted(() -> assertOwnedLineage(processes, query.submission().queryId()));

                processes.revokeTenantMembership();
                var revoked = catchThrowableOfType(() -> client.beginQuery("SELECT CAST(43 AS BIGINT)", Map.of()),
                        PangrovaClientException.class);
                assertThat(revoked).isNotNull().isNotInstanceOf(PangrovaServerException.class);
                assertThat(revoked.errorCode()).isEqualTo(PangrovaErrorCode.ACCESS_DENIED.getCode());
                assertThat(processes.metadataStatementCalls(membershipLookup) - initialMembership).isEqualTo(2L);
                assertThat(processes.metadataStatementCalls(tenantLookup) - initialTenant).isZero();
                assertThat(processes.metadataStatementCalls(placementLookup) - initialPlacement).isOne();
                assertThat(processes.activeTenantReservations()).isZero();
            }
        }
    }

    private static void assertOwnedLineage(IndependentLocalProcesses processes, String queryId) throws Exception {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.prepareStatement(
                        """
                        SELECT category FROM query_lineage_outbox
                        WHERE query_id=? AND delivered_at IS NOT NULL ORDER BY category
                        """)) {
            statement.setString(1, queryId);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("START");
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("TERMINAL");
                assertThat(rows.next()).isFalse();
            }
        }
    }

    @Test
    void independentCoordinatorsShareTenantQuotaAndDrainMixedSql() throws Exception {
        try (var primary = new IndependentLocalProcesses()) {
            primary.startCoordinatorAndFirstWorker();
            seedArrivalTable(primary);
            try (var peer = primary.startPeer()) {
                try {
                    verifySharedQuota(primary, peer);
                } catch (Exception | Error failure) {
                    failure.addSuppressed(new IllegalStateException(
                            "Coordinator diagnostics retained at " + primary.retainDiagnostics()
                                    + " and " + peer.retainDiagnostics()));
                    throw failure;
                }
            }
        }
    }

    @Test
    void fixedArrivalsContinueAcrossCancellationAndLossOfAResultWorker() throws Exception {
        try (var primary = new IndependentLocalProcesses()) {
            primary.startCoordinatorAndFirstWorker();
            seedArrivalTable(primary);
            try (var peer = primary.startPeer()) {
                try {
                    verifyMixedFaultArrivals(primary, peer);
                } catch (Exception | Error failure) {
                    failure.addSuppressed(new IllegalStateException(
                            "Fixed arrival diagnostics retained at " + primary.retainDiagnostics()
                                    + " and " + peer.retainDiagnostics()));
                    throw failure;
                }
            }
        }
    }

    @Test
    void immediateWorkerReplacementFailsAndDrainsTheAlreadyPublishedFlightRoute() throws Exception {
        try (var primary = new IndependentLocalProcesses()) {
            primary.startCoordinatorAndFirstWorker();
            try (var client = primary.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
                var lost = client.beginQuery("SELECT CAST(85 AS BIGINT)", Map.of());
                long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
                var endpoint = awaitResult(lost, deadline);
                primary.crashWorker("local-worker-1");
                assertThatThrownBy(() -> client.openResult(endpoint, deadline).close())
                        .isInstanceOf(TransportException.class);
                var pending = primary.status(lost.submission().queryId());
                assertThat(pending.state()).isEqualTo("RUNNING");
                assertThat(pending.drained()).isFalse();
                assertThat(primary.activeTenantReservations()).isOne();

                primary.replaceExitedWorker("local-worker-1");
                long drainDeadline = System.currentTimeMillis() + TIMEOUT.toMillis();
                var failure = assertDrained(lost, "FAILED", drainDeadline);
                assertThat(failure.error()).isNotNull();
                assertThat(failure.error().message()).contains("Flight result was replaced");
                assertThat(primary.activeTenantReservations()).isZero();
                complete(client, WORKLOADS.get(0), System.nanoTime());
                assertThat(primary.activeTenantReservations()).isZero();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Replacement diagnostics retained at " + primary.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void fixedArrivalsAndCancellationProceedWhileIcebergCatalogSqlIsBlocked() throws Exception {
        try (var primary = new IndependentLocalProcesses()) {
            primary.startCoordinatorAndFirstWorker();
            seedArrivalTable(primary);
            try (var peer = primary.startPeer()) {
                try {
                    verifyBlockedCatalogWindow(primary, peer);
                } catch (Exception | Error failure) {
                    failure.addSuppressed(new IllegalStateException(
                            "Catalog contention diagnostics retained at " + primary.retainDiagnostics()
                                    + " and " + peer.retainDiagnostics()));
                    throw failure;
                }
            }
        }
    }

    private static void verifyBlockedCatalogWindow(IndependentLocalProcesses primary, IndependentLocalProcesses peer)
            throws Exception {
        try (var first = primary.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
                var second = peer.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
                var blocker = primary.metadataDataSource().getConnection();
                var statement = blocker.createStatement()) {
            complete(second, WORKLOADS.get(0), System.nanoTime());
            primary.enableMetadataStatementCounters();
            blocker.setAutoCommit(false);
            statement.execute("LOCK TABLE iceberg_tables IN ACCESS EXCLUSIVE MODE");
            var stalled = first.beginQuery(WORKLOADS.get(1).sql(), Map.of());
            try {
                await("Iceberg catalog read waits on a real PostgreSQL relation lock")
                        .atMost(TIMEOUT).until(() -> waitsForIcebergCatalog(primary));
                var before = primary.status(stalled.submission().queryId());
                assertThat(before.resultEndpoint()).isNull();
                assertThat(before.drained()).isFalse();
                assertThat(primary.activeTenantReservations()).isOne();
                String journalSelect = "SELECT%FROM query_state_journal%";
                String keyedLookup = "SELECT%FROM query_state_journal accepted%"
                        + "WHERE principal = $1 AND idempotency_key_digest = $2%";
                long journalBefore = primary.metadataStatementCalls(journalSelect);
                long keyedBefore = primary.metadataStatementCalls(keyedLookup);
                var successes = new AtomicInteger();
                var http = HttpClient.newHttpClient();
                String largeSql = "SELECT 42 /*" + "x".repeat(1024 * 1024) + "*/";
                String body = JsonMapperFactory.shared().writeValueAsString(Map.of("query", largeSql));
                var oversized = authorizedSubmission(peer, UUID.randomUUID().toString(), body);
                var reply = new AtomicReference<CompletableFuture<HttpResponse<String>>>();
                var sent = new AtomicBoolean();
                LOG.info("event=blocked_catalog_arrival_window count=24 intervalMs=125 concurrency=4");
                offer(List.of(second), 24, Duration.ofMillis(125), 4, List.of(WORKLOADS.get(0)),
                        (client, workload, scheduled) -> {
                            if (sent.compareAndSet(false, true)) {
                                reply.set(http.sendAsync(oversized, HttpResponse.BodyHandlers.ofString()));
                            }
                            if (complete(client, workload, scheduled, true)) successes.incrementAndGet();
                        });
                var largeReply = reply.get().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                assertThat(largeReply.statusCode()).isEqualTo(413);
                assertThat(largeReply.body()).contains("PAYLOAD_TOO_LARGE");
                assertThat(successes.get()).isPositive();
                int rejected = 24 - successes.get();
                long journalReads = primary.metadataStatementCalls(journalSelect) - journalBefore;
                long keyedReads = primary.metadataStatementCalls(keyedLookup) - keyedBefore;
                assertThat(keyedReads).isEqualTo(rejected);
                assertThat(journalReads).isEqualTo(keyedReads);
                LOG.info("event=blocked_catalog_journal_reads drained={} rejected={} keyedReads={} otherReads={}",
                        successes.get(), rejected, keyedReads, journalReads - keyedReads);
                assertThat(waitsForIcebergCatalog(primary)).isTrue();
                assertThat(stalled.cancel()).isEqualTo(CancelOutcome.CANCEL_ACCEPTED);
                assertThat(primary.status(stalled.submission().queryId()).state()).isEqualTo("CANCELLED");
            } finally {
                blocker.rollback();
            }
            long recoveryDeadline = System.currentTimeMillis() + TIMEOUT.toMillis();
            assertDrained(stalled, "CANCELLED", recoveryDeadline);
            assertThat(waitsForIcebergCatalog(primary)).isFalse();
            assertThat(primary.activeTenantReservations()).isZero();
            complete(first, WORKLOADS.get(1), System.nanoTime());
        }
    }

    private static boolean waitsForIcebergCatalog(IndependentLocalProcesses primary) throws java.sql.SQLException {
        try (var connection = primary.metadataDataSource().getConnection();
                var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT EXISTS (
                          SELECT 1 FROM pg_stat_activity
                          WHERE datname = current_database() AND wait_event_type = 'Lock'
                            AND query LIKE '%iceberg_tables%'
                        )
                        """)) {
            if (!rows.next()) throw new AssertionError("PostgreSQL did not return its lock observation");
            return rows.getBoolean(1);
        }
    }

    private static void verifyMixedFaultArrivals(IndependentLocalProcesses primary, IndependentLocalProcesses peer)
            throws Exception {
        try (var first = primary.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
                var second = peer.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            for (var workload : WORKLOADS) complete(second, workload, System.nanoTime());
            LOG.info("event=fault_arrival_window phase=control count=40 intervalMs=125 concurrency=4");
            offer(List.of(second), 40, Duration.ofMillis(125), 4,
                    (client, workload, scheduled) -> complete(client, workload, scheduled, true));
            assertThat(primary.activeTenantReservations()).isZero();

            var lostId = new AtomicReference<String>();
            var cancelledId = new AtomicReference<String>();
            try (var lostHold = holdNextFinishedReport(primary, lostId);
                    var cancelHold = holdNextFinishedReport(peer, cancelledId)) {
                var lost = first.beginQuery("SELECT CAST(83 AS BIGINT)", Map.of());
                lostId.set(lost.submission().queryId());
                var cancelled = second.beginQuery("SELECT CAST(84 AS BIGINT)", Map.of());
                cancelledId.set(cancelled.submission().queryId());
                long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
                var lostEndpoint = awaitResult(lost, deadline);
                awaitResult(cancelled, deadline);
                assertThat(primary.activeTenantReservations()).isEqualTo(2);
                assertThat(primary.status(lostId.get()).state()).isEqualTo("RUNNING");
                assertThat(peer.status(cancelledId.get()).state()).isEqualTo("RUNNING");
                runFaultWindow(primary, second, cancelled, cancelHold);
                assertThatThrownBy(() -> first.openResult(lostEndpoint, deadline).close())
                        .isInstanceOf(TransportException.class);
                long detectionDeadline = System.currentTimeMillis() + Duration.ofSeconds(90).toMillis();
                var failure = lost.awaitStatus(QueryWaitTarget.TERMINAL, detectionDeadline);
                while (!List.of("FAILED", "FINISHED", "CANCELLED").contains(failure.state())) {
                    failure = lost.awaitStatus(QueryWaitTarget.TERMINAL, detectionDeadline);
                }
                assertThat(failure.state()).isEqualTo("FAILED");
                assertThat(failure.drained()).isFalse();
                assertThat(primary.activeTenantReservations()).isOne();
                lostHold.close();
                primary.replaceExitedWorker("local-worker-1");
                long drainDeadline = System.currentTimeMillis() + TIMEOUT.toMillis();
                assertDrained(lost, "FAILED", drainDeadline);
                assertDrained(cancelled, "CANCELLED", drainDeadline);
                assertThat(primary.activeTenantReservations()).isZero();
                complete(first, WORKLOADS.get(1), System.nanoTime());
                assertThat(primary.activeTenantReservations()).isZero();
            }
        }
    }

    private static ProcessStatusReportRelay.ReportHold holdNextFinishedReport(IndependentLocalProcesses process,
            AtomicReference<String> selected) {
        var previous = new HashSet<String>();
        process.reports().deliveries().forEach(delivery -> previous.add(delivery.report().queryId()));
        return process.reports().holdReports(report -> "FINISHED".equals(report.state())
                && !previous.contains(report.queryId())
                && (selected.get() == null || selected.get().equals(report.queryId())));
    }

    private static void runFaultWindow(IndependentLocalProcesses primary, PangrovaRestClient second,
            QueryExecution cancelled, ProcessStatusReportRelay.ReportHold hold)
            throws Exception {
        var firstRejection = new CountDownLatch(1);
        var injected = ManagedExecutorFactory.newSingleThreadExecutor("tenant-fixed-arrival-fault");
        var fault = injected.submit(() -> {
            assertThat(firstRejection.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).isTrue();
            long started = System.nanoTime();
            primary.crashWorker("local-worker-1");
            assertThat(cancelled.cancel()).isEqualTo(CancelOutcome.CANCEL_ACCEPTED);
            hold.close();
            LOG.info("event=fault_arrival_injection workerExited=true cancellationAccepted=true elapsedUs={}",
                    micros(System.nanoTime(), started));
            return null;
        });
        try {
            LOG.info("event=fault_arrival_window phase=fault count=40 intervalMs=125 concurrency=4");
            offer(List.of(second), 40, Duration.ofMillis(125), 4, (client, workload, scheduled) -> {
                if (!complete(client, workload, scheduled, true)) firstRejection.countDown();
            });
            fault.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        } finally {
            ExecutorDrain.shutdownAndAwait(injected, TIMEOUT.toMillis());
        }
    }

    private static QueryStatusResponse assertDrained(QueryExecution query, String expectedState, long deadline) {
        var status = query.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        while (!Boolean.TRUE.equals(status.drained())) {
            status = query.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        }
        assertThat(status.state()).isEqualTo(expectedState);
        return status;
    }

    @Test
    void concurrentReplaysAcrossIndependentCoordinatorsShareTheReceiptAndPhysicalExecution() throws Exception {
        try (var primary = new IndependentLocalProcesses()) {
            primary.startCoordinatorAndFirstWorker();
            try (var peer = primary.startPeer()) {
                try {
                    verifyConcurrentReplay(primary, peer);
                } catch (Exception | Error failure) {
                    failure.addSuppressed(new IllegalStateException(
                            "Replay diagnostics retained at " + primary.retainDiagnostics()
                                    + " and " + peer.retainDiagnostics()));
                    throw failure;
                }
            }
        }
    }

    @Test
    void reconcilesTheSameDurableAcceptanceAcrossCoordinatorsAfterLosingTheCommitResponse() throws Exception {
        var postgres = SharedTestContainers.POSTGRES;
        try (var wire = new PostgresCommitWireFault(postgres.getHost(), postgres.getMappedPort(5432));
                var primary = new IndependentLocalProcesses()) {
            primary.routeCoordinatorDatabaseThrough(wire.port());
            primary.startCoordinatorAndFirstWorker();
            try (var peer = primary.startPeer()) {
                try {
                    verifyCommitResponseLoss(primary, peer, wire);
                } catch (Exception | Error failure) {
                    failure.addSuppressed(new IllegalStateException(
                            "Commit replay diagnostics retained at " + primary.retainDiagnostics()
                                    + " and " + peer.retainDiagnostics()));
                    throw failure;
                } finally {
                    wire.allowReconciliation();
                }
            }
        }
    }

    private static void verifyCommitResponseLoss(IndependentLocalProcesses primary, IndependentLocalProcesses peer,
            PostgresCommitWireFault wire) throws Exception {
        String sql = "SELECT CAST(4242 AS BIGINT)";
        installAcceptanceMarker(primary);
        var mapper = JsonMapperFactory.shared();
        String body = mapper.writeValueAsString(Map.of("query", sql));
        String key = UUID.randomUUID().toString();
        var http = HttpClient.newHttpClient();
        wire.armCommitResponseLoss("test targeted query acceptance");
        var original = http.sendAsync(authorizedSubmission(primary, key, body), HttpResponse.BodyHandlers.ofString());
        assertThat(wire.awaitActualCommit()).as("PostgreSQL committed and JDBC received no acknowledgement").isTrue();
        var frozen = durableAcceptance(primary, sql);
        var replay = http.sendAsync(authorizedSubmission(peer, key, body), HttpResponse.BodyHandlers.ofString());
        wire.allowReconciliation();

        var originalResponse = original.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        assertThat(originalResponse.statusCode()).as("%s", originalResponse.body()).isEqualTo(200);
        var replayResponse = replay.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        assertThat(replayResponse.statusCode()).as("%s", replayResponse.body()).isEqualTo(200);
        var receipt = mapper.readValue(replayResponse.body(), SubmitQueryResponse.class);
        assertThat(receipt).isEqualTo(mapper.readValue(originalResponse.body(), SubmitQueryResponse.class));
        assertThat(receipt.queryId()).isEqualTo(frozen.queryId());
        assertThat(receipt.ownerEndpoint().coordinatorId()).isEqualTo(primary.coordinatorId());
        assertThat(receipt.ownerEndpoint().routeTicket()).isNotBlank();
        assertThat(primary.activeTenantReservations()).isOne();

        try (var client = peer.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var query = client.resumeQuery(receipt);
            long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
            consumeAndDrain(client, query, awaitResult(query, deadline), List.of(4242L), deadline);
            requireReportsFromOwner(primary, query);
        }
        assertThat(peer.reports().deliveries()).noneMatch(delivery ->
                receipt.queryId().equals(delivery.report().queryId()));
        assertThat(durableAcceptance(primary, sql)).isEqualTo(frozen);
        assertThat(primary.activeTenantReservations()).isZero();
    }

    private static void installAcceptanceMarker(IndependentLocalProcesses primary) throws java.sql.SQLException {
        try (var connection = primary.metadataDataSource().getConnection();
                var statement = connection.createStatement()) {
            statement.execute("""
                    CREATE FUNCTION mark_targeted_acceptance() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                      RAISE NOTICE 'test targeted query acceptance';
                      RETURN NEW;
                    END
                    $$
                    """);
            statement.execute("""
                    CREATE TRIGGER mark_targeted_acceptance AFTER INSERT ON query_state_journal
                    FOR EACH ROW WHEN (NEW.idempotency_key_digest IS NOT NULL
                        AND NEW.sql_text = 'SELECT CAST(4242 AS BIGINT)')
                    EXECUTE FUNCTION mark_targeted_acceptance()
                    """);
        }
    }

    private record DurableAcceptanceRow(long order, UUID eventId, String queryId) {}

    private static DurableAcceptanceRow durableAcceptance(IndependentLocalProcesses process, String sql)
            throws java.sql.SQLException {
        try (var connection = process.metadataDataSource().getConnection();
                var statement = connection.prepareStatement("""
                        SELECT id, event_id, query_id FROM query_state_journal
                        WHERE sql_text = ? AND idempotency_key_digest IS NOT NULL
                        """)) {
            statement.setString(1, sql);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                var accepted = new DurableAcceptanceRow(rows.getLong(1), rows.getObject(2, UUID.class),
                        rows.getString(3));
                assertThat(rows.next()).isFalse();
                return accepted;
            }
        }
    }

    private static HttpRequest authorizedSubmission(IndependentLocalProcesses process, String key, String body) {
        String credentials = ProcessSecurityAuthority.USER + ":" + ProcessSecurityAuthority.PASSWORD;
        String authorization = "Basic " + Base64.getEncoder()
                .encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
        return HttpRequest.newBuilder(
                        URI.create("http://127.0.0.1:" + process.coordinatorPort() + "/v1/query/submit"))
                .timeout(TIMEOUT)
                .header("Authorization", authorization)
                .header("Idempotency-Key", key)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
    }

    private static void verifyConcurrentReplay(IndependentLocalProcesses primary, IndependentLocalProcesses peer)
            throws Exception {
        var http = HttpClient.newHttpClient();
        var mapper = JsonMapperFactory.shared();
        var workload = WORKLOADS.get(0);
        String body = mapper.writeValueAsString(Map.of("query", workload.sql()));
        String key = UUID.randomUUID().toString();
        var replies = List.of(primary, peer, peer, primary).stream()
                .map(process -> authorizedSubmission(process, key, body))
                .map(request -> http.sendAsync(request, HttpResponse.BodyHandlers.ofString()))
                .toList();

        var receipts = new ArrayList<SubmitQueryResponse>();
        for (var reply : replies) {
            var response = reply.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            assertThat(response.statusCode()).as("%s", response.body()).isEqualTo(200);
            receipts.add(mapper.readValue(response.body(), SubmitQueryResponse.class));
        }
        var receipt = receipts.get(0);
        assertThat(receipts).containsOnly(receipt);
        assertThat(receipt.ownerEndpoint().coordinatorId()).isIn(primary.coordinatorId(), peer.coordinatorId());
        assertThat(receipt.ownerEndpoint().routeTicket()).isNotBlank();
        var owner = primary.coordinatorId().equals(receipt.ownerEndpoint().coordinatorId()) ? primary : peer;
        var ingress = owner == primary ? peer : primary;
        assertThat(primary.activeTenantReservations()).isOne();
        assertSingleDurableAcceptance(primary, receipt.queryId());

        try (var client = ingress.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var query = client.resumeQuery(receipt);
            long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
            consumeAndDrain(client, query, awaitResult(query, deadline), workload.expected(), deadline);
            requireReportsFromOwner(owner, query);
        }
        assertThat(ingress.reports().deliveries()).noneMatch(delivery ->
                receipt.queryId().equals(delivery.report().queryId()));
        assertThat(primary.activeTenantReservations()).isZero();
    }

    private static void assertSingleDurableAcceptance(IndependentLocalProcesses process, String queryId)
            throws java.sql.SQLException {
        try (var connection = process.metadataDataSource().getConnection();
             var statement = connection.prepareStatement("""
                     SELECT COUNT(*) FROM query_state_journal
                     WHERE query_id = ? AND idempotency_key_digest IS NOT NULL
                     """)) {
            statement.setString(1, queryId);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isOne();
            }
        }
    }

    private static void verifySharedQuota(IndependentLocalProcesses primary, IndependentLocalProcesses peer)
            throws Exception {
        assertThat(peer.coordinatorPid()).isNotEqualTo(primary.coordinatorPid());
        assertThat(peer.coordinatorPort()).isNotEqualTo(primary.coordinatorPort());
        assertThat(peer.hostJdbcUrl()).isEqualTo(primary.hostJdbcUrl());
        primary.enableMetadataStatementCounters();
        try (var first = primary.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
             var second = peer.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var clients = List.of(first, second);
            for (var client : clients) complete(client, WORKLOADS.get(1), System.nanoTime());
            assertThat(primary.activeTenantReservations()).isZero();

            long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
            var firstQuery = first.beginQuery(WORKLOADS.get(1).sql(), Map.of());
            var secondQuery = second.beginQuery(WORKLOADS.get(3).sql(), Map.of());
            var firstEndpoint = awaitResult(firstQuery, deadline);
            var secondEndpoint = awaitResult(secondQuery, deadline);
            assertThat(peer.activeTenantReservations()).isEqualTo(2);

            String journal = "SELECT%FROM query_state_journal%";
            long snapshot = primary.metadataStatementCalls(journal);
            verifyReconnectedStatus(primary, firstQuery);
            verifyReconnectedStatus(peer, secondQuery);
            assertThat(primary.metadataStatementCalls(journal) - snapshot)
                    .as("journal SELECTs for authenticated status reads on live owners").isZero();

            offer(clients, 40, Duration.ofMillis(25), 8, PersistentTenantOverloadE2ETest::reject);
            assertThat(primary.activeTenantReservations()).isEqualTo(2);
            consumeAndDrain(first, firstQuery, firstEndpoint, WORKLOADS.get(1).expected(), deadline);
            assertThat(peer.activeTenantReservations()).isOne();
            consumeAndDrain(second, secondQuery, secondEndpoint, WORKLOADS.get(3).expected(), deadline);
            assertThat(primary.activeTenantReservations()).isZero();

            offer(clients, 80, Duration.ofMillis(125), 2, PersistentTenantOverloadE2ETest::complete);
            assertThat(primary.activeTenantReservations()).isZero();
            assertThat(primary.reports().forwardingFailures()).isEmpty();
            assertThat(peer.reports().forwardingFailures()).isEmpty();
            requireReportsFromOwner(primary, firstQuery);
            requireReportsFromOwner(peer, secondQuery);
        }
    }

    private static void verifyReconnectedStatus(IndependentLocalProcesses process, QueryExecution active) {
        try (var observer = process.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            for (int read = 0; read < 12; read++) {
                var status = observer.getQueryStatus(active.submission().queryId());
                assertThat(status.state()).isNotIn("FAILED", "CANCELLED");
                assertThat(status.resultEndpoint()).isNotNull();
            }
        }
    }

    private static void requireReportsFromOwner(IndependentLocalProcesses process, QueryExecution query) {
        var observed = process.reports().deliveries().stream().map(ProcessStatusReportRelay.Delivery::report)
                .filter(report -> query.submission().queryId().equals(report.queryId())).toList();
        assertThat(observed).isNotEmpty().allSatisfy(report ->
                assertThat(report.reportedAttempt().getExecutionOwner().getOwnerId())
                        .isEqualTo(process.coordinatorId()));
    }

    private static void seedArrivalTable(IndependentLocalProcesses processes) throws Exception {
        processes.createSourceCatalog();
        processes.command("CREATE TABLE " + TABLE + " (id BIGINT, shard BIGINT) PARTITIONED BY (shard)",
                ResultProtocol.GRPC_TLS);
        processes.command("INSERT INTO " + TABLE + " VALUES (0,0),(1,0),(2,0),(3,0)", ResultProtocol.GRPC_TLS);
        processes.command("INSERT INTO " + TABLE + " VALUES (4,1),(5,1),(6,1),(7,1)", ResultProtocol.GRPC_TLS);
    }

    private static void runArrivals(IndependentLocalProcesses processes) throws Exception {
        processes.startCoordinatorAndFirstWorker();
        seedArrivalTable(processes);
        processes.startSecondWorker();

        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            for (var workload : WORKLOADS) {
                long warmupDeadline = System.currentTimeMillis() + TIMEOUT.toMillis();
                var warmup = client.beginQuery(workload.sql(), Map.of());
                consumeAndDrain(client, warmup, awaitResult(warmup, warmupDeadline), workload.expected(), warmupDeadline);
            }
            assertThat(processes.activeTenantReservations()).isZero();

            var first = client.beginQuery("SELECT CAST(81 AS BIGINT)", Map.of());
            var second = client.beginQuery("SELECT CAST(82 AS BIGINT)", Map.of());
            long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
            var firstEndpoint = awaitResult(first, deadline);
            var secondEndpoint = awaitResult(second, deadline);
            assertThat(processes.activeTenantReservations()).isEqualTo(2);

            offer(List.of(client), 45, Duration.ofMillis(50), 8, PersistentTenantOverloadE2ETest::reject);
            assertThat(processes.activeTenantReservations()).isEqualTo(2);
            consumeAndDrain(client, first, firstEndpoint, List.of(81L), deadline);
            consumeAndDrain(client, second, secondEndpoint, List.of(82L), deadline);
            assertThat(processes.activeTenantReservations()).isZero();
            offer(List.of(client), 40, Duration.ofMillis(200), 1, PersistentTenantOverloadE2ETest::complete);
            assertThat(processes.activeTenantReservations()).isZero();
            assertThat(processes.reports().forwardingFailures()).isEmpty();
        }
    }

    @FunctionalInterface
    private interface Arrival {
        void run(PangrovaRestClient client, Workload workload, long scheduled);
    }

    private static void offer(List<PangrovaRestClient> clients, int count, Duration interval, int concurrency,
                              Arrival operation) throws Exception {
        offer(clients, count, interval, concurrency, WORKLOADS, operation);
    }

    private static void offer(List<PangrovaRestClient> clients, int count, Duration interval, int concurrency,
            List<Workload> workloads, Arrival operation) throws Exception {
        var pool = ManagedExecutorFactory.newScheduledThreadPool("tenant-overload-arrivals", concurrency);
        var jobs = new ArrayList<Future<?>>(count);
        long first = System.nanoTime() + interval.toNanos();
        try {
            for (int index = 0; index < count; index++) {
                long scheduled = first + index * interval.toNanos();
                var workload = workloads.get(index % workloads.size());
                var client = clients.get(index % clients.size());
                jobs.add(pool.schedule(() -> operation.run(client, workload, scheduled),
                        Math.max(0, scheduled - System.nanoTime()), TimeUnit.NANOSECONDS));
            }
            for (var job : jobs) job.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        } finally {
            ExecutorDrain.shutdownAndAwait(pool, TIMEOUT.toMillis());
        }
    }

    private static void reject(PangrovaRestClient client, Workload workload, long scheduled) {
        long started = System.nanoTime();
        var failure = catchThrowableOfType(() -> client.beginQuery(workload.sql(), Map.of()),
                PangrovaClientException.class);
        long rejected = System.nanoTime();
        assertThat(failure).isNotNull().isNotInstanceOf(PangrovaServerException.class);
        assertThat(failure.errorCode()).isEqualTo(PangrovaErrorCode.TENANT_QUOTA_EXCEEDED.getCode());
        LOG.info("event=tenant_arrival result=quota_rejection workload={} submitUs={} queueUs={}",
                workload.name(), micros(rejected, scheduled), micros(started, scheduled));
    }

    private static void complete(PangrovaRestClient client, Workload workload, long scheduled) {
        complete(client, workload, scheduled, false);
    }

    private static boolean complete(PangrovaRestClient client, Workload workload, long scheduled,
            boolean allowQuotaRejection) {
        long started = System.nanoTime();
        long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
        QueryExecution query;
        try {
            query = client.beginQuery(workload.sql(), Map.of());
        } catch (PangrovaClientException failure) {
            if (!allowQuotaRejection || failure instanceof PangrovaServerException
                    || !PangrovaErrorCode.TENANT_QUOTA_EXCEEDED.getCode().equals(failure.errorCode())) throw failure;
            LOG.info("event=tenant_arrival result=quota_rejection workload={} submitUs={} queueUs={}",
                    workload.name(), micros(System.nanoTime(), scheduled), micros(started, scheduled));
            return false;
        }
        long submitted = System.nanoTime();
        var endpoint = awaitResult(query, deadline);
        long ready = System.nanoTime();
        var timing = consumeAndDrain(client, query, endpoint, workload.expected(), deadline);
        LOG.info("event=tenant_arrival result=drained workload={} submitUs={} queueUs={} readyUs={} "
                        + "firstRowUs={} lastRowUs={} eofUs={} drainUs={}",
                workload.name(), micros(submitted, scheduled), micros(started, scheduled),
                micros(ready, scheduled), micros(timing.firstRow(), scheduled),
                micros(timing.lastRow(), scheduled), micros(timing.eof(), scheduled),
                micros(timing.drained(), scheduled));
        return true;
    }

    private static long micros(long timestamp, long origin) {
        return TimeUnit.NANOSECONDS.toMicros(timestamp - origin);
    }

    private record Workload(String name, String sql, List<Long> expected) { }
}
