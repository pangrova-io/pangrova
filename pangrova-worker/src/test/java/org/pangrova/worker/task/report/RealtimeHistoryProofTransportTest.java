package org.pangrova.worker.task.report;

import com.google.protobuf.Any;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.observability.noop.NoOpMetricsProvider;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.protocol.v2.LanceRealtimeHistoryObserveRequest;
import org.pangrova.protocol.v2.LanceRealtimeEventStoreObserveRequest;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.tls.PemMutualTls;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RealtimeHistoryProofTransportTest {
    @Test
    void onlyHistoryUsesTheDigestAndAnUnconfirmedReplyIsNeverRetried(@TempDir Path root) throws Exception {
        try (var ca = new TestTlsAuthority(root)) {
            var peer = ca.issue("history-coordinator", "localhost", false);
            var identity = ca.issue("history-worker", "localhost", false);
            var client = PemMutualTls.context(identity.certificateChain(), identity.privateKey(), ca.root());
            var tls = PemMutualTls.context(peer.certificateChain(), peer.privateKey(), ca.root());
            var server = HttpsServer.create(new InetSocketAddress("localhost", 0), 2);
            try (var reporter = new RemoteTaskStatusReporter("https://localhost:1", new NoOpTracingProvider(),
                    new NoOpMetricsProvider(), "history-test", client)) {
                server.setHttpsConfigurator(new HttpsConfigurator(tls) {
                    @Override public void configure(HttpsParameters params) {
                        var settings = getSSLContext().getDefaultSSLParameters();
                        settings.setNeedClientAuth(true);
                        params.setSSLParameters(settings);
                    }
                });
                var count = new AtomicInteger();
                var path = new AtomicReference<String>();
                var body = new AtomicReference<byte[]>();
                var reply = new AtomicReference<byte[]>();
                server.createContext("/v1/task/", exchange -> {
                    try (exchange) {
                        count.incrementAndGet();
                        path.set(exchange.getRequestURI().getPath());
                        body.set(exchange.getRequestBody().readAllBytes());
                        var bytes = reply.get();
                        exchange.getResponseHeaders().set("Content-Type", TaskStatusWire.MEDIA_TYPE);
                        exchange.sendResponseHeaders(200, bytes.length);
                        exchange.getResponseBody().write(bytes);
                    }
                });
                server.start();
                assertThat(reporter.realtimeEventProof()).isEmpty();
                reporter.installFileTransport("https://localhost:" + server.getAddress().getPort(), client);
                var proof = reporter.realtimeEventProof().orElseThrow();
                long deadline = System.currentTimeMillis() + 30_000;
                var history = RuntimeCommand.newBuilder()
                        .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_REALTIME_HISTORY_OBSERVE)
                        .setPayload(Any.pack(LanceRealtimeHistoryObserveRequest.newBuilder()
                                .setExecutionId("history-proof").setDeadlineEpochMs(deadline).build())).build();
                var digest = ProtocolChecksums.sha256(history.toByteString()).getDigest().toByteArray();
                assertThatThrownBy(() -> proof.requireOriginal(history, 1)).isInstanceOf(IllegalStateException.class);
                assertThat(count.get()).isZero();
                reply.set(digest);
                proof.requireOriginal(history, deadline);
                assertThat(path.get()).isEqualTo("/v1/task/realtime-history/proof");
                assertThat(body.get()).hasSize(32).containsExactly(digest);
                byte[] wrong = digest.clone();
                wrong[0] ^= 1;
                for (var invalid : new byte[][] {wrong, Arrays.copyOf(digest, 31), Arrays.copyOf(digest, 33)}) {
                    reply.set(invalid);
                    int before = count.get();
                    assertThatThrownBy(() -> proof.requireOriginal(history, deadline))
                            .isInstanceOf(IllegalStateException.class);
                    assertThat(count.get()).isEqualTo(before + 1);
                }
                var event = RuntimeCommand.newBuilder()
                        .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_REALTIME_EVENT_STORE_OBSERVE)
                        .setPayload(Any.pack(LanceRealtimeEventStoreObserveRequest.newBuilder()
                                .setDeadlineEpochMs(deadline).build())).build();
                reply.set(event.toByteArray());
                proof.requireOriginal(event, deadline);
                assertThat(path.get()).isEqualTo("/v1/task/realtime-event/proof");
                assertThat(body.get()).containsExactly(event.toByteArray());
            } finally {
                server.stop(0);
            }
        }
    }
}
