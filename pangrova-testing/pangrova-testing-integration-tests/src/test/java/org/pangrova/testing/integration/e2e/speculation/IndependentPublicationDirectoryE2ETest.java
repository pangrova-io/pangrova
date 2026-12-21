package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationCatalog;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.transport.client.exception.TransportException;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.pangrova.testing.integration.e2e.speculation.ProcessQueryResults.awaitResult;
import static org.pangrova.testing.integration.e2e.speculation.ProcessQueryResults.consumeAndDrain;

/** Exercises publication visibility and durable reader pins across two Coordinator processes. */
@E2ETest
class IndependentPublicationDirectoryE2ETest extends ContainerTestBase {
    private static final String SOURCE = "spec_catalog.default.publication_source";
    private static final String DYNAMIC = "spec_catalog.default.publication_test";
    private static final String DIRECTORY = "WITH registry AS (%FROM registry LEFT JOIN published ON TRUE%";
    private static final String READ_DYNAMIC = "SELECT id FROM " + DYNAMIC;

    @Test
    void observesPublishSuspendDropAndNameReuseWithoutLosingAnAdmittedRead() throws Exception {
        try (var writer = new IndependentLocalProcesses()) {
            writer.startCoordinatorAndFirstWorker();
            writer.createSourceCatalog();
            writer.command("CREATE TABLE " + SOURCE + " (id BIGINT)", ResultProtocol.GRPC_TLS);
            writer.command("INSERT INTO " + SOURCE + " VALUES (41)", ResultProtocol.GRPC_TLS);
            try (var reader = writer.startPeer()) {
                try {
                    verifyPublication(writer, reader);
                } catch (Exception | Error failure) {
                    failure.addSuppressed(new IllegalStateException(
                            "Publication diagnostics at " + writer.retainDiagnostics()
                                    + " and " + reader.retainDiagnostics()));
                    throw failure;
                }
            }
        }
    }

    @Test
    @org.junit.jupiter.api.parallel.ResourceLock("pangrova-shuffle-acceptance-aws-properties")
    void replacingTheResultWorkerReleasesTheGenerationPinAndRemoteShuffleTogether() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                verifyPublishedResultWorkerLoss(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Published read recovery diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyPublishedResultWorkerLoss(IndependentLocalProcesses processes) throws Exception {
        var flight = ResultProtocol.GRPC_TLS;
        processes.startCoordinatorAndFirstWorker();
        processes.createSourceCatalog();
        processes.command("CREATE TABLE " + SOURCE + " (id BIGINT)", flight);
        for (int id = 1; id <= 4; id++) {
            processes.command("INSERT INTO " + SOURCE + " VALUES (" + id + ")," + "(" + id + ")", flight);
        }
        processes.query("CREATE DYNAMIC TABLE " + DYNAMIC + " TARGET_LAG = 'PT5M' AS SELECT id FROM " + SOURCE,
                flight);
        var name = MaterializationId.parse(ProcessSecurityAuthority.TENANT + "/" + DYNAMIC);
        var catalog = new JdbcMaterializationCatalog(processes.metadataDataSource());
        UUID generation = catalog.findPublished(name).orElseThrow().generation().value();
        processes.startSecondWorker();
        var sql = "SELECT id, COUNT(*) AS occurrences FROM " + DYNAMIC + " GROUP BY id ORDER BY id";

        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var query = client.beginQuery(sql, Map.of());
            var id = query.submission().queryId();
            long deadline = System.currentTimeMillis() + Duration.ofSeconds(60).toMillis();
            var endpoint = awaitResult(query, deadline);
            await("published snapshot and shuffle allocation retained by the same query")
                    .atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                        assertThat(readerPins(processes.metadataDataSource(), id)).containsExactly(generation);
                        assertThat(hasRemoteAllocation(processes.metadataDataSource(), id)).isTrue();
                        assertThat(processes.remoteShuffleObjectsReleased()).isFalse();
                        assertThat(processes.activeTenantReservations()).isOne();
                    });
            var worker = processes.reports().registrations().stream()
                    .map(ProcessStatusReportRelay.Registration::request)
                    .filter(request -> request.resultServerPort() == endpoint.port()
                            && request.httpHost().equals(endpoint.host()))
                    .findFirst().orElseThrow();
            processes.crashWorker(worker.workerId());
            assertThatThrownBy(() -> client.openResult(endpoint, deadline).close())
                    .isInstanceOf(TransportException.class);
            assertThat(readerPins(processes.metadataDataSource(), id)).containsExactly(generation);
            assertThat(processes.activeTenantReservations()).isOne();
            processes.replaceExitedWorker(worker.workerId());

            long recoveryDeadline = System.currentTimeMillis() + Duration.ofSeconds(60).toMillis();
            var status = query.awaitStatus(QueryWaitTarget.DRAINED, recoveryDeadline);
            while (!Boolean.TRUE.equals(status.drained())) {
                status = query.awaitStatus(QueryWaitTarget.DRAINED, recoveryDeadline);
            }
            assertThat(status.state()).isEqualTo("FAILED");
            assertThat(readerPins(processes.metadataDataSource(), id)).isEmpty();
            assertThat(hasRemoteAllocation(processes.metadataDataSource(), id)).isFalse();
            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
            assertThat(processes.activeTenantReservations()).isZero();
            assertThat(catalog.findPublished(name).orElseThrow().generation().value()).isEqualTo(generation);

            var rerun = client.beginQuery(sql, Map.of());
            long rerunDeadline = System.currentTimeMillis() + Duration.ofSeconds(30).toMillis();
            consumeAndDrain(client, rerun, awaitResult(rerun, rerunDeadline), List.of(1L, 2L, 3L, 4L), rerunDeadline);
            assertThat(processes.activeTenantReservations()).isZero();
        }
    }

    private static boolean hasRemoteAllocation(DataSource source, String queryId) throws SQLException {
        try (var connection = source.getConnection();
                var statement = connection.prepareStatement(
                        "SELECT 1 FROM shuffle.shuffle_allocation WHERE query_id=?")) {
            statement.setString(1, queryId);
            try (var rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    private static void verifyPublication(IndependentLocalProcesses writer, IndependentLocalProcesses reader)
            throws Exception {
        writer.enableMetadataStatementCounters();
        var catalog = new JdbcMaterializationCatalog(writer.metadataDataSource());
        var name = MaterializationId.parse(ProcessSecurityAuthority.TENANT + "/" + DYNAMIC);
        assertThat(catalog.findPublished(name)).isEmpty();
        requireAbsent(reader);
        writer.query("CREATE DYNAMIC TABLE " + DYNAMIC + " TARGET_LAG = 'PT5M' AS SELECT id FROM " + SOURCE,
                ResultProtocol.GRPC_TLS);
        var original = catalog.findPublished(name).orElseThrow().generation().value();

        try (var client = reader.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            long deadline = System.currentTimeMillis() + Duration.ofSeconds(90).toMillis();
            var admitted = client.beginQuery(READ_DYNAMIC, Map.of());
            var endpoint = awaitResult(admitted, deadline);
            String queryId = admitted.submission().queryId();
            assertThat(readerPins(writer.metadataDataSource(), queryId)).containsExactly(original);
            long steady = writer.metadataStatementCalls(DIRECTORY);
            var repeated = client.beginQuery(READ_DYNAMIC, Map.of());
            consumeAndDrain(client, repeated, awaitResult(repeated, deadline), List.of(41L), deadline);
            assertThat(writer.metadataStatementCalls(DIRECTORY) - steady).isZero();

            writer.query("ALTER DYNAMIC TABLE " + DYNAMIC + " SUSPEND", ResultProtocol.GRPC_TLS);
            // New queries still read the same head and own a separate reader pin.
            var paused = catalog.findPublished(name).orElseThrow();
            assertThat(paused.state()).isEqualTo(org.pangrova.materialization.api.enums.ObjectState.SUSPENDED);
            assertThat(paused.generation().value()).isEqualTo(original);
            var suspendedRead = client.beginQuery(READ_DYNAMIC, Map.of());
            consumeAndDrain(client, suspendedRead, awaitResult(suspendedRead, deadline), List.of(41L), deadline);
            assertThat(readerPins(writer.metadataDataSource(), queryId)).containsExactly(original);
            consumeAndDrain(client, admitted, endpoint, List.of(41L), deadline);
            assertThat(readerPins(writer.metadataDataSource(), queryId)).isEmpty();

            writer.query("DROP DYNAMIC TABLE " + DYNAMIC, ResultProtocol.GRPC_TLS);
            requireAbsent(reader);
            writer.query("CREATE DYNAMIC TABLE " + DYNAMIC
                    + " TARGET_LAG = 'PT5M' REFRESH_MODE = SNAPSHOT AS SELECT id + 1 AS id FROM " + SOURCE, ResultProtocol.GRPC_TLS);
            var successor = catalog.findPublished(name).orElseThrow().generation().value();
            assertThat(successor).isNotEqualTo(original);
            var recreated = client.beginQuery(READ_DYNAMIC, Map.of());
            var priorEndpoint = awaitResult(recreated, deadline);
            String priorQueryId = recreated.submission().queryId();
            assertThat(readerPins(writer.metadataDataSource(), priorQueryId)).containsExactly(successor);

            // An admitted reader must still receive its own generation after a second Coordinator publishes.
            writer.command("INSERT INTO " + SOURCE + " VALUES (70)", ResultProtocol.GRPC_TLS);
            writer.query("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH", ResultProtocol.GRPC_TLS);
            var latest = ProcessMaterializationOracle.assertPublished(writer, DYNAMIC, "FULL", null, 42L, 71L);
            assertThat(latest).isNotIn(original, successor);
            var refreshed = client.beginQuery(READ_DYNAMIC + " ORDER BY id", Map.of());
            var latestEndpoint = awaitResult(refreshed, deadline);
            String latestQueryId = refreshed.submission().queryId();
            assertThat(readerPins(writer.metadataDataSource(), latestQueryId)).containsExactly(latest);
            assertThat(readerPins(writer.metadataDataSource(), priorQueryId)).containsExactly(successor);
            consumeAndDrain(client, refreshed, latestEndpoint, List.of(42L, 71L), deadline);
            assertThat(readerPins(writer.metadataDataSource(), latestQueryId)).isEmpty();
            assertThat(readerPins(writer.metadataDataSource(), priorQueryId)).containsExactly(successor);
            verifyGcRetainsUndrainedResult(writer.metadataDataSource(), priorQueryId, successor);
            consumeAndDrain(client, recreated, priorEndpoint, List.of(42L), deadline);
            assertThat(readerPins(writer.metadataDataSource(), priorQueryId)).isEmpty();
            assertThat(writer.activeTenantReservations()).isZero();
        }
    }

    private static void verifyGcRetainsUndrainedResult(DataSource authority, String queryId, UUID generation)
            throws SQLException {
        var gc = new JdbcMaterializationRepository(authority);
        // Advance only the collector's clock. The client still owns its original, unread Flight result.
        var pin = gc.findReaderPins(new GenerationId(generation)).stream()
                .filter(value -> queryId.equals(value.reader().id())).findFirst().orElseThrow();
        var afterLease = pin.expiresAt().plus(Duration.ofHours(1));
        gc.purgeExpiredReaderPins(afterLease, 64);
        assertThat(readerPins(authority, queryId)).containsExactly(generation);
        assertThat(gc.findCollectableGenerations(afterLease, afterLease, 64))
                .noneMatch(candidate -> candidate.id().value().equals(generation));
        org.slf4j.LoggerFactory.getLogger(IndependentPublicationDirectoryE2ETest.class)
                .info("GC retained query={} generation={} lease={} collector={}",
                        queryId, generation, pin.expiresAt(), afterLease);
    }

    private static void requireAbsent(IndependentLocalProcesses reader) throws Exception {
        try (var client = reader.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            long deadline = System.currentTimeMillis() + Duration.ofSeconds(30).toMillis();
            var source = client.beginQuery("SELECT id FROM " + SOURCE, Map.of());
            consumeAndDrain(client, source, awaitResult(source, deadline), List.of(41L), deadline);
        }
        var rejected = reader.executeSql(READ_DYNAMIC, ResultProtocol.GRPC_TLS, Duration.ofSeconds(30));
        assertThat(rejected.exitCode()).isNotZero();
        assertThat(rejected.errors().toLowerCase(Locale.ROOT)).contains("validation failed", "not found");
    }

    private static List<UUID> readerPins(DataSource authority, String queryId) throws SQLException {
        try (var connection = authority.getConnection();
             var statement = connection.prepareStatement("""
                     SELECT generation_id FROM materialization.reader_pins
                     WHERE reader_kind='QUERY' AND reader_id=?
                     """)) {
            statement.setString(1, queryId);
            try (var rows = statement.executeQuery()) {
                var generations = new ArrayList<UUID>();
                while (rows.next()) generations.add(rows.getObject(1, UUID.class));
                return generations;
            }
        }
    }
}
