package org.pangrova.worker.task.report;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.observability.noop.NoOpMetricsProvider;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.protocol.catalog.IcebergMixedReadQualification;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.tls.PemMutualTls;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExternalIcebergProofTransportTest {
    @Test
    void sealRequiresLivePrivatePeerAndOnlyAcceptsNoContent(@TempDir Path directory) throws Exception {
        try (var ca = new TestTlsAuthority(directory)) {
            var peer = ca.issue("proof-coordinator", "localhost", false);
            var identity = ca.issue("proof-worker", "localhost", false);
            var client = PemMutualTls.context(identity.certificateChain(), identity.privateKey(), ca.root());
            var tls = PemMutualTls.context(peer.certificateChain(), peer.privateKey(), ca.root());
            var server = HttpsServer.create(new InetSocketAddress("localhost", 0), 2);
            try {
                server.setHttpsConfigurator(new HttpsConfigurator(tls) {
                    @Override public void configure(HttpsParameters params) {
                        var settings = getSSLContext().getDefaultSSLParameters();
                        settings.setNeedClientAuth(true);
                        params.setSSLParameters(settings);
                    }
                });
                var count = new AtomicInteger();
                var status = new AtomicInteger(403);
                var received = new AtomicReference<byte[]>();
                server.createContext(IcebergMixedReadQualification.EXTERNAL_PROOF_PATH, exchange -> {
                    try (exchange) {
                        count.incrementAndGet();
                        if ("POST".equals(exchange.getRequestMethod()) && "Bearer test-proof".equals(
                                exchange.getRequestHeaders().getFirst("Authorization"))) {
                            received.set(exchange.getRequestBody().readAllBytes());
                            exchange.sendResponseHeaders(status.get(), -1);
                        } else {
                            exchange.sendResponseHeaders(401, -1);
                        }
                    }
                });
                server.start();
                var origin = "https://localhost:" + server.getAddress().getPort();
                try (var reporter = new RemoteTaskStatusReporter("https://localhost:1", new NoOpTracingProvider(),
                        new NoOpMetricsProvider(), "test-proof", client)) {
                    var seal = TaskAdmissionSealRequest.newBuilder()
                            .setDeadlineEpochMs(System.currentTimeMillis() + 30_000).build();
                    assertThatThrownBy(() -> reporter.requireExternalIcebergProof(seal))
                            .isInstanceOf(IllegalStateException.class);
                    reporter.installFileTransport(origin, client);
                    assertThatThrownBy(() -> reporter.requireExternalIcebergProof(
                            seal.toBuilder().setDeadlineEpochMs(1).build())).isInstanceOf(IllegalStateException.class);
                    assertThat(count.get()).isZero();
                    assertThatThrownBy(() -> reporter.requireExternalIcebergProof(seal))
                            .isInstanceOf(IllegalStateException.class).hasMessageContaining("was not confirmed (HTTP 403)");
                    assertThat(received.get()).containsExactly(seal.toByteArray());
                    status.set(204);
                    reporter.requireExternalIcebergProof(seal);
                    assertThat(count.get()).isEqualTo(2);
                }
            } finally {
                server.stop(0);
            }
        }
    }
}
