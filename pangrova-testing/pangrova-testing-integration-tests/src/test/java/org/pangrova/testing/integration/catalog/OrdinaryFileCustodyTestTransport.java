package org.pangrova.testing.integration.catalog;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsExchange;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange;
import org.pangrova.observability.noop.NoOpMetricsProvider;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.rest.task.TaskFileCustodyWire;
import org.pangrova.server.coordinator.http.endpoint.CoordinatorTaskResource;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.tls.PemMutualTls;
import org.pangrova.worker.task.report.RemoteTaskStatusReporter;

import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.nio.file.Files;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.Optional;

/** The actual task HTTP client and custody handler on an isolated mutually authenticated channel. */
final class OrdinaryFileCustodyTestTransport implements AutoCloseable {
    private final RemoteTaskStatusReporter worker;
    private final HttpsServer server;

    OrdinaryFileCustodyTestTransport(TestTlsAuthority ca, WorkerExecutionIdentity assignment,
            OrdinaryFileCustodyExchange exchange) throws Exception {
        var coordinator = ca.issue("custody-coordinator", "localhost", false);
        var client = ca.issue("custody-worker", "localhost", false);
        var coordinatorTls = PemMutualTls.context(coordinator.certificateChain(), coordinator.privateKey(), ca.root());
        var workerTls = PemMutualTls.context(client.certificateChain(), client.privateKey(), ca.root());
        final java.security.cert.Certificate expected;
        try (var input = Files.newInputStream(client.certificateChain())) {
            expected = CertificateFactory.getInstance("X.509").generateCertificate(input);
        }
        var receiver = new CoordinatorTaskResource.FileCustody(cert ->
                expected.equals(cert) ? Optional.of(assignment) : Optional.empty(), exchange);
        server = HttpsServer.create(new InetSocketAddress("localhost", 0), 8);
        server.setHttpsConfigurator(new HttpsConfigurator(coordinatorTls) {
            @Override public void configure(HttpsParameters parameters) {
                var tls = getSSLContext().getDefaultSSLParameters();
                tls.setNeedClientAuth(true);
                parameters.setSSLParameters(tls);
            }
        });
        server.createContext("/v1/task/file-custody", message -> {
            try (message) {
                var tls = ((HttpsExchange) message).getSSLSession();
                var cert = (X509Certificate) tls.getPeerCertificates()[0];
                if (!"POST".equals(message.getRequestMethod()) || !"Bearer fixture-task-service".equals(
                        message.getRequestHeaders().getFirst("Authorization"))) {
                    message.sendResponseHeaders(403, -1);
                    return;
                }
                var response = receiver.receive(cert, message.getRequestBody()).toByteArray();
                message.getResponseHeaders().set("Content-Type", "application/x-protobuf");
                message.sendResponseHeaders(200, response.length);
                message.getResponseBody().write(response);
            }
        });
        var http = HttpClient.newBuilder().sslContext(workerTls)
                .connectTimeout(Duration.ofSeconds(3)).followRedirects(HttpClient.Redirect.NEVER).build();
        worker = new RemoteTaskStatusReporter("https://localhost:" + server.getAddress().getPort(), http,
                new NoOpTracingProvider(), new NoOpMetricsProvider(), "fixture-task-service");
        server.start();
    }

    TaskFileCustodyReply send(TaskFileCustodyWire owner, TaskFileCustodyRequest request) {
        return worker.exchangeFile(owner, request, System.currentTimeMillis() + 30_000);
    }

    @Override
    public void close() {
        worker.close();
        server.stop(0);
    }
}
