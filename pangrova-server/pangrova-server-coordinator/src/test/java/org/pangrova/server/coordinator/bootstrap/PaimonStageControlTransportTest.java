package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.protocol.catalog.CompactionStageLocator;
import org.pangrova.protocol.catalog.PaimonStageExchange;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.PaimonStageMessages;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.protocol.catalog.enums.PaimonStageOperation;

/** Transport-only qualification using actual local TLS, independent peer credentials and bounded calls. */
class PaimonStageControlTransportTest {
    @TempDir
    Path directory;

    @Test
    void verifiedDeploymentPeerAndOriginalRequestCrossTheDedicatedHttpsListener() throws Exception {
        try (var ca = new TestTlsAuthority(directory)) {
            var identity = ca.issue("coordinator", "localhost", false);
            var settings = settings(ca, identity, Duration.ofSeconds(2));
            var peer = peer();
            var credential = UUID.randomUUID().toString();
            var call = call();
            var actualCalls = new AtomicInteger();
            try (var transport = start(settings,
                    (session, authorization) -> ("Bearer " + credential).equals(authorization)
                            ? Optional.of(peer) : Optional.empty(),
                    (authenticated, supplied) -> {
                        assertThat(authenticated).isEqualTo(peer);
                        assertThat(supplied).isEqualTo(call);
                        actualCalls.incrementAndGet();
                        return CompactionStageFrames.encode(true, CompactionStageFrames.MAX_REPLY_BYTES);
                    })) {
                var result = client(ca).send(request(transport, credential, call),
                        HttpResponse.BodyHandlers.ofByteArray());
                assertThat(result.statusCode()).isEqualTo(200);
                assertThat(result.headers().firstValue("Content-Type")).contains("application/json");
                try (var input = new java.io.ByteArrayInputStream(result.body())) {
                    assertThat(CompactionStageFrames.read(input, CompactionStageFrames.MAX_REPLY_BYTES, Boolean.class))
                            .isTrue();
                }
                assertThat(actualCalls).hasValue(1);
            }
        }
    }

    @Test
    void rejectedOperationNeverReturnsTheServiceFailureToTheWorker() throws Exception {
        try (var ca = new TestTlsAuthority(directory)) {
            var settings = settings(ca, ca.issue("coordinator", "localhost", false), Duration.ofSeconds(2));
            var credential = UUID.randomUUID().toString();
            var peer = peer();
            try (var transport = start(settings,
                    (session, authorization) -> ("Bearer " + credential).equals(authorization)
                            ? Optional.of(peer) : Optional.empty(),
                    (authenticated, supplied) -> {
                        throw new IllegalStateException("private stage failure", new java.io.IOException(credential));
                    })) {
                var response = client(ca).send(request(transport, credential, call()),
                        HttpResponse.BodyHandlers.ofByteArray());
                assertThat(response.statusCode()).isEqualTo(409);
                assertThat(response.body()).isEmpty();
            }
        }
    }

    @Test
    void closeDoesNotReportActualCallbackDrainUntilAdmittedOperationReturns() throws Exception {
        try (var ca = new TestTlsAuthority(directory)) {
            var settings = settings(ca, ca.issue("coordinator", "localhost", false), Duration.ofMillis(25));
            var credential = UUID.randomUUID().toString();
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var peer = peer();
            try (var transport = start(settings,
                    (session, authorization) -> ("Bearer " + credential).equals(authorization)
                            ? Optional.of(peer) : Optional.empty(),
                    (authenticated, supplied) -> {
                        entered.countDown();
                        try {
                            if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("operation not joined");
                            return CompactionStageFrames.encode(true, CompactionStageFrames.MAX_REPLY_BYTES);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(interrupted);
                        }
                    })) {
                var ongoing = client(ca).sendAsync(request(transport, credential, call()),
                        HttpResponse.BodyHandlers.discarding());
                try {
                    assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                    assertThatThrownBy(transport::close).isInstanceOf(IllegalStateException.class)
                            .hasMessageContaining("not actually terminated");
                } finally {
                    release.countDown();
                }
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5))
                        .ignoreExceptions().untilAsserted(transport::close);
                assertThat(ongoing.handle((response, failure) -> true).get(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    private static CompactionStageControlTransport start(CompactionStageControlTransport.Settings settings,
            CompactionStageControlTransport.PeerAuthenticator peers,
            CompactionStageControlTransport.StageCalls<PaimonStageMessages.Call> calls) {
        var route = new CompactionStageControlTransport.Endpoint<>(
                PaimonStageExchange.PATH, PaimonStageMessages.Call.class, calls);
        return CompactionStageControlTransport.start(settings, peers, java.util.List.of(route));
    }

    private static CompactionStageControlTransport.Settings settings(TestTlsAuthority ca,
            TestTlsAuthority.Identity identity, Duration drain) throws Exception {
        return new CompactionStageControlTransport.Settings(new InetSocketAddress("localhost", 0),
                TestHttpsEndpoint.serverContext(ca.root(), identity), 4, 2, 4, drain);
    }

    private static HttpClient client(TestTlsAuthority ca) throws Exception {
        return HttpClient.newBuilder().sslContext(TestHttpsEndpoint.trustContext(ca.root()))
                .connectTimeout(Duration.ofSeconds(5)).build();
    }

    private static HttpRequest request(CompactionStageControlTransport transport, String credential,
            PaimonStageMessages.Call call) throws Exception {
        var uri = URI.create("https://localhost:" + transport.address().getPort() + PaimonStageExchange.PATH);
        return HttpRequest.newBuilder(uri).header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + credential).timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.ofByteArray(
                        CompactionStageFrames.write(call, CompactionStageFrames.MAX_COMMAND_BYTES))).build();
    }

    private static IssuedCompactionStages.Peer peer() {
        return new IssuedCompactionStages.Peer("worker", WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId(UUID.randomUUID().toString())
                .setIncarnationId(UUID.randomUUID().toString()).build());
    }

    private static PaimonStageMessages.Call call() {
        var ref = new CompactionStageLocator(UUID.randomUUID(), UUID.randomUUID(), 1, 0, 0,
                UUID.randomUUID(), "a".repeat(64));
        return new PaimonStageMessages.Call(ref, PaimonStageOperation.ACTIVE, CompactionStageFrames.value(null));
    }
}
