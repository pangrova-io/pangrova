package org.pangrova.testing.integration.catalog;

import com.google.protobuf.Any;
import com.google.protobuf.MessageLite;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsExchange;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.observability.noop.NoOpMetricsProvider;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.protocol.catalog.LanceOrdinaryPublicationInvocation;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.http.OrdinaryPublicationCandidateSubmission;
import org.pangrova.protocol.http.OrdinaryPublicationProofRequest;
import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.WritePreparationOutcome;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.tls.PemMutualTls;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.dataset.NativeDatasetControlService;
import org.pangrova.worker.dataset.OrdinaryPublicationControl;
import org.pangrova.worker.memory.AllocationListener;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.report.RemoteTaskStatusReporter;

import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.execution.NativeTaskExecutor;
import org.pangrova.worker.exchange.NativeExchangeTransport;

import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/** Worker dispatch and private transport; deterministic metadata stands in for the separate official Native test. */
final class OrdinaryPublicationWorkerRoute {
    private OrdinaryPublicationWorkerRoute() {}

    static void verify(Path directory, WorkerCatalogRuntime catalogs, LanceOrdinaryPublication publication,
            PrepareDistributedWriteRequest input) throws Exception {
        var endpoint = new AtomicReference<URI>();
        var proof = new AtomicReference<org.pangrova.protocol.http.OriginalOrdinaryPublicationProof>();
        var candidate = OrdinaryPublicationWire.encodeCandidate(new byte[] {2, 6}, new byte[] {3, 8}, 1);
        var calls = new AtomicInteger();
        try (var ca = new TestTlsAuthority(directory); var tasks = TaskManager.forHttpWiringOnly();
                var executor = new NativeTaskExecutor();
                var exchangeTransport = new NativeExchangeTransport(executor)) {
            var localIdentity = tasks.workerExecutionIdentity().toProto();
            var original = input.toBuilder().setOrdinaryTargetWorker(localIdentity)
                    .setInvocationId(java.util.UUID.randomUUID().toString().replace("-", "")).build();
            var receipt = PrepareDistributedWriteResult.newBuilder().setSdkJoined(true)
                    .setOutcome(WritePreparationOutcome.WRITE_PREPARATION_OUTCOME_PREPARED)
                    .setInvocationId(original.getInvocationId())
                    .setCommitFingerprint(original.getCommitFingerprint()).build();
            var coordinator = ca.issue("publication-coordinator", "localhost", false);
            var client = ca.issue("publication-worker", "localhost", false);
            var serverTls = PemMutualTls.context(coordinator.certificateChain(), coordinator.privateKey(), ca.root());
            var workerTls = PemMutualTls.context(client.certificateChain(), client.privateKey(), ca.root());
            Certificate expected;
            try (var chain = Files.newInputStream(client.certificateChain())) {
                expected = CertificateFactory.getInstance("X.509").generateCertificate(chain);
            }
            var server = HttpsServer.create(new InetSocketAddress("localhost", 0), 8);
            server.setHttpsConfigurator(new HttpsConfigurator(serverTls) {
                @Override public void configure(HttpsParameters parameters) {
                    var tls = getSSLContext().getDefaultSSLParameters();
                    tls.setNeedClientAuth(true);
                    parameters.setSSLParameters(tls);
                }
            });
            var bytes = new AtomicLong();
            server.createContext("/v1/task/ordinary-publication/proof", message -> {
                try (var exchange = (HttpsExchange) message) {
                    verifyPeer(exchange, expected);
                    var body = OrdinaryPublicationProofRequest.parseFrom(exchange.getRequestBody());
                    assertThat(body.getOriginal()).isEqualTo(original);
                    assertThat(calls.getAndIncrement()).isZero();
                    send(exchange, proof.get());
                }
            });
            server.createContext("/v1/task/ordinary-publication/complete", message -> {
                try (var exchange = (HttpsExchange) message) {
                    verifyPeer(exchange, expected);
                    var body = OrdinaryPublicationCandidateSubmission.parseFrom(exchange.getRequestBody());
                    assertThat(body.getOriginal()).isEqualTo(original);
                    assertThat(OrdinaryPublicationWire.requireCandidate(body.getCandidate())).isEqualTo(candidate);
                    assertThat(calls.getAndIncrement()).isEqualTo(2);
                    send(exchange, receipt);
                }
            });
            server.start();
            var address = "https://localhost:" + server.getAddress().getPort();
            try (var reporter = new RemoteTaskStatusReporter(address, new NoOpTracingProvider(),
                    new NoOpMetricsProvider(), "fixture-service", workerTls)) {
                reporter.installFileTransport(address, workerTls);
                var memory = new AllocationListener() {
                    private boolean sealed;
                    @Override public synchronized long reserve(long wanted) {
                        if (sealed) return 0;
                        bytes.addAndGet(wanted);
                        return wanted;
                    }
                    @Override public synchronized long sealAndGetOutstandingBytes() {
                        sealed = true;
                        return bytes.get();
                    }
                    @Override public void unreserve(long returned) { bytes.addAndGet(-returned); }
                };
                var path = new OrdinaryPublicationControl(original.getOrdinaryTargetWorkerId(),
                        localIdentity, endpoint::get,
                        reporter.ordinaryPublicationTransport().orElseThrow(), (request, wire, local) -> {
                            assertThat(request).isEqualTo(original);
                            assertThat(wire).isEqualTo(proof.get());
                            assertThat(local.getOrdinaryOssWritePolicy().getScopeSha256())
                                    .isEqualTo(original.getReservation().getExactRevisionScopeSha256());
                            assertThat(calls.getAndIncrement()).isOne();
                            assertThat(bytes.get()).isEqualTo(64L << 20);
                            return candidate;
                        }, memory);
                tasks.observeControlEpoch(original.getControlEpoch());
                var control = new NativeDatasetControlService(tasks, catalogs, memory, path);
                var worker = new WorkerHttpServer(new WorkerHttpServer.WorkerHttpConfig(
                        0, "localhost", 0, "fixture-service", "grpc"), tasks, exchangeTransport, null, control);
                try {
                    worker.start();
                    var route = URI.create("http://localhost:" + worker.getPort() + "/v1/native-dataset/control");
                    endpoint.set(route);
                    var issue = new SourcePrepareInvocation(original.getExecutionId(), original.getCommitFingerprint(),
                            original.getInvocationId(), 0, "", route.toString(),
                            OrdinaryPublicationWire.requestDigest(original));
                    proof.set(OrdinaryPublicationWire.encodeProof(
                            new LanceOrdinaryPublicationInvocation(issue, publication)));
                    var command = RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                            .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_DISTRIBUTED_WRITE)
                            .setPayload(Any.pack(original)).build();
                    var invocation = HttpRequest.newBuilder(route).timeout(Duration.ofSeconds(15))
                            .header("X-Internal-Auth", "fixture-service")
                            .header("Content-Type", "application/octet-stream")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(command.toByteArray())).build();
                    var response = HttpClient.newHttpClient().send(invocation, HttpResponse.BodyHandlers.ofByteArray());
                    assertThat(response.statusCode()).isEqualTo(200);
                    var result = RuntimeCommandResponse.parseFrom(response.body());
                    assertThat(result.getSuccess()).isTrue();
                    assertThat(result.getPayload().unpack(PrepareDistributedWriteResult.class)).isEqualTo(receipt);
                    assertThat(calls.get()).isEqualTo(3);
                    assertThat(bytes.get()).isZero();
                } finally {
                    worker.stop();
                }
            } finally {
                server.stop(0);
            }
        }
    }

    private static void verifyPeer(HttpsExchange exchange, Certificate expected) throws IOException {
        assertThat(exchange.getSSLSession().getPeerCertificates()[0]).isEqualTo(expected);
        assertThat(exchange.getRequestMethod()).isEqualTo("POST");
        assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer fixture-service");
    }

    private static void send(HttpsExchange exchange, MessageLite message) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", TaskStatusWire.MEDIA_TYPE);
        exchange.sendResponseHeaders(200, message.getSerializedSize());
        message.writeTo(exchange.getResponseBody());
    }
}
