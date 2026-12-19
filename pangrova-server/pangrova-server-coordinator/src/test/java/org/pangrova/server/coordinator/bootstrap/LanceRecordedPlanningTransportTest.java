package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.tls.PemMutualTls;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual HTTPS/authentication and live-scope gates, without claiming PostgreSQL or Native execution. */
class LanceRecordedPlanningTransportTest {
    @TempDir
    Path directory;

    @Test
    void reverseLookupRejectsUnauthenticatedMismatchedAndRetiredPlanningRequests() throws Exception {
        try (var ca = new TestTlsAuthority(directory)) {
            var identity = ca.issue("coordinator", "localhost", false);
            var settings = new CompactionStageControlTransport.Settings(new InetSocketAddress("localhost", 0),
                    PemMutualTls.context(identity.certificateChain(), identity.privateKey(), ca.root()),
                    4, 2, 4, Duration.ofSeconds(2));
            var worker = ca.issue("planning-worker", "localhost", false);
            var client = HttpClient.newBuilder().sslContext(PemMutualTls.context(
                    worker.certificateChain(), worker.privateKey(), ca.root()))
                    .connectTimeout(Duration.ofSeconds(5)).build();
            var anonymous = HttpClient.newBuilder().sslContext(TestHttpsEndpoint.trustContext(ca.root()))
                    .connectTimeout(Duration.ofSeconds(5)).build();
            var runs = new LanceRecordedPlanningRuns(1);
            var roles = new CoordinatorStageServices(Map.of(LanceRecordedPlanningRuns.class, () -> runs));
            var credential = UUID.randomUUID().toString();
            var peer = new IssuedCompactionStages.Peer("worker",
                    new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                            UUID.randomUUID().toString(), UUID.randomUUID().toString()));
            UUID run = UUID.randomUUID();
            var original = new LanceRecordedPlanningCommand(1, run, "a".repeat(64));
            var otherScope = new LanceRecordedPlanningCommand(1, run, "b".repeat(64));
            var originalReads = new AtomicInteger();
            var endpoint = roles.lanceRecordedPlanningEndpoint();
            try (var transport = CompactionStageControlTransport.startMutualTls(settings,
                    (tls, token) -> ("Bearer " + credential).equals(token) ? Optional.of(peer) : Optional.empty(),
                    List.of(endpoint))) {
                var uri = URI.create("https://localhost:" + transport.address().getPort() + endpoint.path());
                try (var ignored = runs.hold(original, () -> {
                    originalReads.incrementAndGet();
                    throw new IllegalStateException("fixture stops before durable source read");
                }, () -> {})) {
                    org.assertj.core.api.Assertions.assertThatThrownBy(
                            () -> status(anonymous, uri, credential, original)).isInstanceOf(java.io.IOException.class);
                    assertThat(status(client, uri, "not-enrolled", original)).isEqualTo(403);
                    assertThat(status(client, uri, credential, otherScope)).isEqualTo(409);
                    assertThat(originalReads).hasValue(0);
                    assertThat(status(client, uri, credential, original)).isEqualTo(409);
                    assertThat(originalReads).hasValue(1);
                }
                assertThat(status(client, uri, credential, original)).isEqualTo(409);
                assertThat(originalReads).hasValue(1);
            }
        }
    }

    @Test
    void finalizationTaskLookupUsesExistingHttpsPeerAuthentication() throws Exception {
        try (var ca = new TestTlsAuthority(directory)) {
            var server = ca.issue("coordinator", "localhost", false);
            var settings = new CompactionStageControlTransport.Settings(new InetSocketAddress("localhost", 0),
                    TestHttpsEndpoint.serverContext(ca.root(), server), 4, 2, 4, Duration.ofSeconds(2));
            var client = HttpClient.newBuilder().sslContext(TestHttpsEndpoint.trustContext(ca.root())).build();
            var identity = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                    UUID.randomUUID().toString(), UUID.randomUUID().toString());
            var peer = new IssuedCompactionStages.Peer("original-worker", identity);
            var locator = new org.pangrova.protocol.catalog.LanceCompactionFinalCommand(1,
                    org.pangrova.protocol.catalog.enums.LanceFinalizationRole.PRODUCER,
                    UUID.randomUUID(), "a".repeat(64), "b".repeat(32), "c".repeat(64));
            var reads = new AtomicInteger();
            var endpoint = LanceFinalizationTaskEndpoint.bind((authenticated, command) -> {
                assertThat(authenticated).isEqualTo(peer);
                assertThat(command).isEqualTo(locator);
                reads.incrementAndGet();
                throw new IllegalStateException("no live original issuance in this transport fixture");
            });
            var credential = UUID.randomUUID().toString();
            try (var transport = CompactionStageControlTransport.start(settings,
                    (tls, token) -> ("Bearer " + credential).equals(token) ? Optional.of(peer) : Optional.empty(),
                    List.of(endpoint))) {
                var url = URI.create("https://localhost:" + transport.address().getPort() + endpoint.path());
                assertThat(status(client, url, "not-enrolled", locator)).isEqualTo(403);
                assertThat(reads).hasValue(0);
                assertThat(status(client, url, credential, locator)).isEqualTo(409);
                assertThat(reads).hasValue(1);
            }
        }
    }

    private static int status(HttpClient client, URI endpoint, String credential,
            Object command) throws Exception {
        var body = CompactionStageFrames.write(command, LanceRecordedPlanningCommand.MAX_BYTES);
        var request = HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json").header("Authorization", "Bearer " + credential)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
        return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
    }
}
