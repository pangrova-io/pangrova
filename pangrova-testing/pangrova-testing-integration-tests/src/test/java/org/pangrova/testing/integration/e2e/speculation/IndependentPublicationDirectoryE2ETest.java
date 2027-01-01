package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.transport.client.exception.TransportException;

import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.pangrova.testing.integration.e2e.speculation.ProcessQueryResults.awaitResult;
import static org.pangrova.testing.integration.e2e.speculation.ProcessQueryResults.consumeAndDrain;

/** Exercises publication visibility and undrained results across two Coordinator processes. */
@E2ETest
class IndependentPublicationDirectoryE2ETest extends ContainerTestBase {
    private static final String SOURCE = "spec_catalog.default.publication_source";
    private static final String DYNAMIC = "spec_catalog.default.publication_test";
    private static final String READ_DYNAMIC = "SELECT id FROM " + DYNAMIC;

    @Test
    void observesPublishSuspendDropAndNameReuseWithoutLosingAnAdmittedRead() throws Exception {
        try (var writer = new IndependentLocalProcesses()) {
            writer.enableMaterializationDefinitions();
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
    void replacingTheResultWorkerReleasesTheQueryAndRemoteShuffleTogether() throws Exception {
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
        processes.enableMaterializationDefinitions();
        processes.startCoordinatorAndFirstWorker();
        processes.createSourceCatalog();
        processes.command("CREATE TABLE " + SOURCE + " (id BIGINT)", flight);
        for (int id = 1; id <= 4; id++) {
            processes.command("INSERT INTO " + SOURCE + " VALUES (" + id + ")," + "(" + id + ")", flight);
        }
        processes.query("CREATE DYNAMIC TABLE " + DYNAMIC + " TARGET_LAG = 'PT5M' AS SELECT id FROM " + SOURCE,
                flight);
        UUID generation = published(processes).generation().orElseThrow();
        processes.startSecondWorker();
        var sql = "SELECT id, COUNT(*) AS occurrences FROM " + DYNAMIC + " GROUP BY id ORDER BY id";

        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var query = client.beginQuery(sql, Map.of());
            var id = query.submission().queryId();
            long deadline = System.currentTimeMillis() + Duration.ofSeconds(60).toMillis();
            var endpoint = awaitResult(query, deadline);
            await("published snapshot and shuffle allocation retained by the same query")
                    .atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                        assertThat(processes.history(id).retired()).contains(false);
                        assertThat(processes.shuffle(id).evidence().getAllocationsCount()).isPositive();
                        assertThat(processes.remoteShuffleObjectsReleased()).isFalse();
                        assertThat(processes.activeTenantReservations()).isOne();
                    });
            var worker = processes.acceptedWorkerRegistrations().stream()
                    .filter(request -> request.resultServerPort() == endpoint.port()
                            && request.httpHost().equals(endpoint.host()))
                    .findFirst().orElseThrow();
            processes.crashWorker(worker.workerId());
            assertThatThrownBy(() -> client.openResult(endpoint, deadline).close())
                    .isInstanceOf(TransportException.class);
            assertThat(processes.history(id).retired()).contains(false);
            assertThat(processes.activeTenantReservations()).isOne();
            processes.replaceExitedWorker(worker.workerId());

            long recoveryDeadline = System.currentTimeMillis() + Duration.ofSeconds(60).toMillis();
            var status = query.awaitStatus(QueryWaitTarget.DRAINED, recoveryDeadline);
            while (!Boolean.TRUE.equals(status.drained())) {
                status = query.awaitStatus(QueryWaitTarget.DRAINED, recoveryDeadline);
            }
            assertThat(status.state()).isEqualTo("FAILED");
            assertThat(processes.history(id).retired()).contains(true);
            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
            assertThat(processes.activeTenantReservations()).isZero();
            assertThat(published(processes).generation()).contains(generation);

            var rerun = client.beginQuery(sql, Map.of());
            long rerunDeadline = System.currentTimeMillis() + Duration.ofSeconds(30).toMillis();
            consumeAndDrain(client, rerun, awaitResult(rerun, rerunDeadline), List.of(1L, 2L, 3L, 4L), rerunDeadline);
            assertThat(processes.activeTenantReservations()).isZero();
        }
    }

    private static void verifyPublication(IndependentLocalProcesses writer, IndependentLocalProcesses reader)
            throws Exception {
        assertThat(writer.publication(DYNAMIC)).isEmpty();
        requireAbsent(reader);
        writer.query("CREATE DYNAMIC TABLE " + DYNAMIC + " TARGET_LAG = 'PT5M' AS SELECT id FROM " + SOURCE,
                ResultProtocol.GRPC_TLS);
        var first = published(writer);
        var original = first.generation().orElseThrow();

        try (var client = reader.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            long deadline = System.currentTimeMillis() + Duration.ofSeconds(90).toMillis();
            var admitted = client.beginQuery(READ_DYNAMIC, Map.of());
            var endpoint = awaitResult(admitted, deadline);
            String queryId = admitted.submission().queryId();
            assertThat(reader.history(queryId).retired()).contains(false);
            var repeated = client.beginQuery(READ_DYNAMIC, Map.of());
            consumeAndDrain(client, repeated, awaitResult(repeated, deadline), List.of(41L), deadline);

            writer.query("ALTER DYNAMIC TABLE " + DYNAMIC + " SUSPEND", ResultProtocol.GRPC_TLS);
            // New queries still read the same head and own a separate admission.
            var paused = published(writer);
            assertThat(paused.suspended()).isTrue();
            assertThat(paused.incarnation()).isEqualTo(first.incarnation());
            assertThat(paused.generation().orElseThrow()).isEqualTo(original);
            var suspendedRead = client.beginQuery(READ_DYNAMIC, Map.of());
            consumeAndDrain(client, suspendedRead, awaitResult(suspendedRead, deadline), List.of(41L), deadline);
            assertThat(reader.history(queryId).retired()).contains(false);
            consumeAndDrain(client, admitted, endpoint, List.of(41L), deadline);
            assertThat(reader.history(queryId).retired()).contains(true);

            writer.query("DROP DYNAMIC TABLE " + DYNAMIC, ResultProtocol.GRPC_TLS);
            requireAbsent(reader);
            writer.query("CREATE DYNAMIC TABLE " + DYNAMIC
                    + " TARGET_LAG = 'PT5M' REFRESH_MODE = SNAPSHOT AS SELECT id + 1 AS id FROM " + SOURCE, ResultProtocol.GRPC_TLS);
            var replacement = published(writer);
            assertThat(replacement.incarnation()).isNotEqualTo(first.incarnation());
            var successor = replacement.generation().orElseThrow();
            assertThat(successor).isNotEqualTo(original);
            var recreated = client.beginQuery(READ_DYNAMIC, Map.of());
            var priorEndpoint = awaitResult(recreated, deadline);
            String priorQueryId = recreated.submission().queryId();
            assertThat(reader.history(priorQueryId).retired()).contains(false);

            // An admitted reader must still receive its own generation after a second Coordinator publishes.
            writer.command("INSERT INTO " + SOURCE + " VALUES (70)", ResultProtocol.GRPC_TLS);
            writer.query("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH", ResultProtocol.GRPC_TLS);
            var selected = published(writer);
            assertThat(selected.incarnation()).isEqualTo(replacement.incarnation());
            assertThat(selected.publishedDigest()).isNotEqualTo(replacement.publishedDigest());
            var latest = selected.generation().orElseThrow();
            assertThat(latest).isNotIn(original, successor);
            var refreshed = client.beginQuery(READ_DYNAMIC + " ORDER BY id", Map.of());
            var latestEndpoint = awaitResult(refreshed, deadline);
            String latestQueryId = refreshed.submission().queryId();
            assertThat(reader.history(latestQueryId).retired()).contains(false);
            assertThat(reader.history(priorQueryId).retired()).contains(false);
            consumeAndDrain(client, refreshed, latestEndpoint, List.of(42L, 71L), deadline);
            assertThat(reader.history(latestQueryId).retired()).contains(true);
            assertThat(reader.history(priorQueryId).retired()).contains(false);
            assertThat(reader.activeTenantReservations()).isOne();
            consumeAndDrain(client, recreated, priorEndpoint, List.of(42L), deadline);
            assertThat(reader.history(priorQueryId).retired()).contains(true);
            assertThat(writer.activeTenantReservations()).isZero();
        }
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

    private static ProcessPublication published(IndependentLocalProcesses processes) throws Exception {
        var result = processes.publication(DYNAMIC).orElseThrow();
        assertThat(result.generation()).isPresent();
        assertThat(result.publishedDigest()).matches("[a-f0-9]{64}");
        assertThat(result.definitionDigest()).matches("[a-f0-9]{64}");
        return result;
    }
}
