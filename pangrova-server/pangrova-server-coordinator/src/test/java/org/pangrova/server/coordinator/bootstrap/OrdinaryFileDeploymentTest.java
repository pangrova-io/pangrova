package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordination.api.membership.WorkerSnapshot;
import org.pangrova.coordinator.query.task.TaskStatusReceiver;
import org.pangrova.coordinator.query.task.TaskStatusReceiverContext;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.testinfra.StatusOnlyQueryManagerFixture;
import org.pangrova.coordinator.transport.ShuffleTlsConfig;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.server.coordinator.http.CoordinatorHttpServer;
import org.pangrova.server.coordinator.http.CoordinatorHttpServerContext;
import org.pangrova.server.coordinator.http.endpoint.ExternalIcebergIssuedReadProofResource;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.tls.PemMutualTls;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.channels.ServerSocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class OrdinaryFileDeploymentTest {
    @TempDir
    Path workspace;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void existingPkiAndLiveRegistryDeliverToOriginalTaskLookupOnIsolatedPort(boolean enableProof) throws Exception {
        var registered = new InMemoryWorkerRegistry();
        var tasks = new CoordinatorTaskTracker();
        var workers = new WorkerManager(20_000, 60_000, registered);
        var queries = StatusOnlyQueryManagerFixture.create(workers, tasks);
        var receiver = new TaskStatusReceiver(TaskStatusReceiverContext.withoutSpeculation(
                queries, tasks, workers, new InMemoryWriteCommitJournal()));
        String token = UUID.randomUUID().toString();
        try (var pki = new TestTlsAuthority(workspace);
                var auth = new AuthenticationManager(List.of())) {
            var serverCertificate = pki.issue("coordinator", "localhost", false);
            var clientCertificate = pki.issue("worker", "localhost", false);
            X509Certificate client;
            try (var input = Files.newInputStream(clientCertificate.certificateChain())) {
                client = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
            }
            var endpoint = new ShuffleTlsConfig(serverCertificate.certificateChain(), serverCertificate.privateKey(),
                    pki.root(), "localhost");
            var pin = Sha256Digests.sha256Hex(client.getEncoded());
            long now = System.currentTimeMillis();
            var worker = new WorkerSnapshot("worker", "localhost", 8080, 9090, 2, null, List.of(), "NONE",
                    0.1, 0, 1024L, now, now, 0, null, "dGVzdA==",
                    UUID.randomUUID().toString(), UUID.randomUUID().toString());
            registered.register(worker);
            int port;
            try (var socket = ServerSocketChannel.open()) {
                socket.bind(new InetSocketAddress("localhost", 0));
                port = ((InetSocketAddress) socket.getLocalAddress()).getPort();
            }
            var file = workspace.resolve("enrollment.json");
            JsonMapperFactory.create().writeValue(file.toFile(), Map.of("port", port, "version", 1,
                    "peers", Map.of(pin, worker.registrationIdentity())));
            var observed = new AtomicReference<String>();
            var exchange = new OrdinaryFileCustodyExchange(id -> {
                observed.set(id);
                return null; // No task was issued: authenticated delivery must not create storage authority.
            }, new NativeWriteCommitTracker(), ignored -> { throw new AssertionError("Unexpected storage write"); });
            var originalAttempt = new AtomicReference<org.pangrova.protocol.v2.TaskAttemptId>();
            var multipart = new org.pangrova.coordinator.generation.GenerationMultipartEndpoint((peer, attempt) -> {
                assertThat(peer).isEqualTo(worker.registrationIdentity());
                originalAttempt.set(attempt);
                return Optional.empty();
            });
            var control = OrdinaryFileDeployment.control(OrdinaryFileDeployment.readRoster(file), endpoint, registered,
                    new CoordinatorBootstrapConfig.WorkerHealthConfig(60_000, 120_000, 1_000), exchange,
                    Optional.empty(), Optional.empty(), Optional.of(multipart));
            var delivered = new AtomicReference<TaskAdmissionSealRequest>();
            ExternalIcebergIssuedReadProofResource.OriginalRead proof = (peer, seal) -> {
                assertThat(peer).isEqualTo(worker.registrationIdentity());
                delivered.set(seal); // Fixture proves routing only, not original task/role/registry qualification.
            };
            var selectedControl = enableProof ? new CoordinatorHttpServer.FileControl(
                    control.port(), control.tls(), control.custody(), Optional.of(proof)) : control;
            var context = new CoordinatorHttpServerContext(receiver, null, null, auth, null, null,
                    null, null, null, null, token, null, null, null, null, null, null, null, null, null, null, null, null);
            var server = new CoordinatorHttpServer(new InetSocketAddress("localhost", 0), context,
                    null, null, Optional.of(selectedControl));
            try {
                server.start();
                var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10))
                        .sslContext(PemMutualTls.context(clientCertificate.certificateChain(),
                                clientCertificate.privateKey(), pki.root())).build();
                String original = "original-task";
                var payload = TaskFileCustodyRequest.newBuilder().setTaskId(original).build().toByteArray();
                var request = HttpRequest.newBuilder(URI.create("https://localhost:" + port + "/v1/task/file-custody"))
                        .timeout(Duration.ofSeconds(10)).header("Content-Type", TaskStatusWire.MEDIA_TYPE)
                        .header("Authorization", "Bearer " + token).POST(HttpRequest.BodyPublishers.ofByteArray(payload))
                        .build();
                assertThat(http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(409);
                assertThat(observed.get()).isEqualTo(original);
                var process = worker.registrationIdentity();
                var attempt = org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setTaskId("multipart-task")
                        .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                                .setAdmissionDomainId(process.admissionDomainId())
                                .setIncarnationId(process.incarnationId())).build();
                byte[] load = org.pangrova.protocol.http.GenerationMultipartCall.newBuilder()
                        .setAttempt(attempt).setOrdinal(0)
                        .setLoad(org.pangrova.protocol.http.GenerationMultipartCall.Empty.getDefaultInstance())
                        .build().toByteArray();
                var callback = HttpRequest.newBuilder(URI.create("https://localhost:" + port
                                + org.pangrova.protocol.rest.task.GenerationMultipartWire.PATH))
                        .timeout(Duration.ofSeconds(10)).header("Content-Type", TaskStatusWire.MEDIA_TYPE)
                        .header("Authorization", "Bearer " + token).POST(HttpRequest.BodyPublishers.ofByteArray(load))
                        .build();
                assertThat(http.send(callback, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(409);
                assertThat(originalAttempt.getAndSet(null)).isEqualTo(attempt);
                var originalSeal = TaskAdmissionSealRequest.newBuilder()
                        .setProtocol(CanonicalProtocolIdentity.current())
                        .setAttempt(attempt.toBuilder().setQueryOrJobId("query").setPlanEpoch(1).setFencingToken(1)
                                .setControlEpoch(1).setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                                        .setOwnerId("coordinator").setOwnerIncarnation("boot").setFencingToken(1)))
                        .setDeadlineEpochMs(now + Duration.ofSeconds(60).toMillis())
                        .setCanonicalRequestChecksum(Checksum.newBuilder()
                                .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                                .setDigest(ByteString.copyFrom(new byte[32]))).build();
                String route = ExternalIcebergIssuedReadProofResource.PATH;
                var publicProof = proofRequest("http://localhost:" + server.getPort() + route, token, originalSeal);
                assertThat(http.send(publicProof, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(404);
                assertThat(delivered.get()).isNull();
                var privateProof = proofRequest("https://localhost:" + port + route, token, originalSeal);
                var response = http.send(privateProof, HttpResponse.BodyHandlers.ofByteArray());
                assertThat(response.statusCode()).isEqualTo(enableProof ? 204 : 404);
                if (enableProof) {
                    assertThat(response.body()).isEmpty();
                    assertThat(delivered.getAndSet(null)).isEqualTo(originalSeal);
                } else {
                    assertThat(delivered.get()).isNull();
                }

                registered.unregister(worker.registrationIdentity());
                assertThat(http.send(privateProof, HttpResponse.BodyHandlers.discarding()).statusCode())
                        .isEqualTo(enableProof ? 403 : 404);
                assertThat(delivered.get()).isNull();
                assertThat(http.send(callback, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(403);
                assertThat(originalAttempt.get()).isNull();
                assertThat(control.custody().verifiedPeers().apply(client)).isEmpty();
            } finally {
                server.stop();
            }
        }
    }

    private static HttpRequest proofRequest(String uri, String token, TaskAdmissionSealRequest seal) {
        return HttpRequest.newBuilder(URI.create(uri)).timeout(Duration.ofSeconds(10))
                .header("Content-Type", TaskStatusWire.MEDIA_TYPE).header("Authorization", "Bearer " + token)
                .POST(HttpRequest.BodyPublishers.ofByteArray(seal.toByteArray())).build();
    }
}
