package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.coordinator.query.statement.PaimonWorkerStageOperations;
import org.pangrova.protocol.catalog.PaimonStageExchange;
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
            try (var transport = PaimonStageControlTransport.start(settings,
                    (session, authorization) -> ("Bearer " + credential).equals(authorization)
                            ? Optional.of(peer) : Optional.empty(),
                    (authenticated, supplied) -> {
                        assertThat(authenticated).isEqualTo(peer);
                        assertThat(supplied).isEqualTo(call);
                        actualCalls.incrementAndGet();
                        return PaimonStageMessages.encode(true, PaimonStageExchange.MAX_REPLY_BYTES);
                    })) {
                var result = client(ca).send(request(transport, credential, call),
                        HttpResponse.BodyHandlers.ofByteArray());
                assertThat(result.statusCode()).isEqualTo(200);
                assertThat(result.headers().firstValue("Content-Type")).contains("application/json");
                try (var input = new java.io.ByteArrayInputStream(result.body())) {
                    assertThat(PaimonStageMessages.read(input, PaimonStageExchange.MAX_REPLY_BYTES, Boolean.class))
                            .isTrue();
                }
                assertThat(actualCalls).hasValue(1);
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
            try (var transport = PaimonStageControlTransport.start(settings,
                    (session, authorization) -> ("Bearer " + credential).equals(authorization)
                            ? Optional.of(peer) : Optional.empty(),
                    (authenticated, supplied) -> {
                        entered.countDown();
                        try {
                            if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("operation not joined");
                            return PaimonStageMessages.encode(true, PaimonStageExchange.MAX_REPLY_BYTES);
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

    private static PaimonStageControlTransport.Settings settings(TestTlsAuthority ca,
            TestTlsAuthority.Identity identity, Duration drain) throws Exception {
        return new PaimonStageControlTransport.Settings(new InetSocketAddress("localhost", 0),
                TestHttpsEndpoint.serverContext(ca.root(), identity), 4, 2, 4, drain);
    }

    private static HttpClient client(TestTlsAuthority ca) throws Exception {
        return HttpClient.newBuilder().sslContext(TestHttpsEndpoint.trustContext(ca.root()))
                .connectTimeout(Duration.ofSeconds(5)).build();
    }

    private static HttpRequest request(PaimonStageControlTransport transport, String credential,
            PaimonStageMessages.Call call) throws Exception {
        var uri = URI.create("https://localhost:" + transport.address().getPort() + PaimonStageExchange.PATH);
        return HttpRequest.newBuilder(uri).header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + credential).timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.ofByteArray(
                        PaimonStageMessages.write(call, PaimonStageExchange.MAX_COMMAND_BYTES))).build();
    }

    private static PaimonWorkerStageOperations.Peer peer() {
        return new PaimonWorkerStageOperations.Peer("worker", WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId(UUID.randomUUID().toString())
                .setIncarnationId(UUID.randomUUID().toString()).build());
    }

    private static PaimonStageMessages.Call call() {
        var ref = new PaimonStageExchange.Ref(UUID.randomUUID(), 0, 0, UUID.randomUUID(), "a".repeat(64));
        return new PaimonStageMessages.Call(ref, PaimonStageOperation.ACTIVE, PaimonStageMessages.value(null));
    }
}
