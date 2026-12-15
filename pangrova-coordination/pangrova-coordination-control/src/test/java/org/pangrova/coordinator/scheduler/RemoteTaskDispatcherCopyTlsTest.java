package org.pangrova.coordinator.scheduler;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.CanonicalTaskRequestTestFixture;
import org.pangrova.coordinator.transport.ShuffleTlsConfig;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionFinalReply;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;
import org.pangrova.transport.http.tls.PemMutualTls;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.protocol.rest.copy.CopySourceReadHttp;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.testing.testkit.TestExchangeTransport;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.catalog.LanceFinalizationHandler;
import org.pangrova.worker.http.endpoint.LanceFinalizationResource;
import org.pangrova.worker.task.TaskManager;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.security.cert.X509Certificate;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The actual Coordinator dispatcher must never route a private ticket to HTTP. */
class RemoteTaskDispatcherCopyTlsTest {
    @TempDir Path directory;
    private WorkerHttpServer worker;
    private RemoteTaskDispatcher dispatcher;
    private TaskManager manager;

    @BeforeEach
    void setUp() {
        manager = TaskManager.forHttpWiringOnly();
    }

    @AfterEach
    void close() throws Exception {
        if (dispatcher != null) dispatcher.close();
        if (worker != null) worker.stop();
        if (manager != null) manager.close();
    }

    @Test
    void routesPrivateTaskToRegisteredMutualTlsPortForBothDispatchPaths() throws Exception {
        var certs = certificates();
        manager.observeControlEpoch(1);
        worker = new WorkerHttpServer(new WorkerHttpServer.WorkerHttpConfig(
                0, "localhost", 0, "test-secret", "grpc",
                new WorkerHttpServer.CopyTaskTls(certs.serverCert(), certs.serverKey(), certs.ca())),
                manager, TestExchangeTransport.INSTANCE);
        worker.start();
        dispatcher = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(),
                new NoOpTracingProvider(), "test-secret");
        dispatcher.configureCopyTaskTls(new ShuffleTlsConfig(
                certs.clientCert(), certs.clientKey(), certs.ca(), "localhost"));
        WorkerInfo target = workerInfo(1, worker.getCopyTaskTlsPort());

        // HTTP port 1 is deliberately unreachable. A real Worker pre-Native
        // rejection proves both dispatch paths reached the mTLS listener.
        assertThatThrownBy(() -> dispatcher.dispatch(copyTask(), target))
                .rootCause().hasMessageContaining("configured Native input runtime");
        assertThatThrownBy(() -> dispatcher.dispatchAsync(copyTask(), target)
                .get(5, TimeUnit.SECONDS))
                .rootCause().hasMessageContaining("configured Native input runtime");
    }

    @Test
    void originalLanceFinalizationIsAvailableOnlyOnTheExistingMutualTlsListener() throws Exception {
        var certs = certificates();
        worker = new WorkerHttpServer(new WorkerHttpServer.WorkerHttpConfig(
                0, "localhost", 0, "test-secret", "grpc",
                new WorkerHttpServer.CopyTaskTls(certs.serverCert(), certs.serverKey(), certs.ca())),
                manager, TestExchangeTransport.INSTANCE);
        // Synthetic semantic output: this test proves real transport and mounting, not SDK execution.
        var intent = "1".repeat(64);
        var digest = "2".repeat(64);
        var invocation = new SourcePrepareInvocation(new UUID(1, 1).toString(), intent, "a".repeat(32),
                LanceCompactionFinalCommand.pageIndex(LanceFinalizationRole.PRODUCER),
                LanceCompactionFinalCommand.afterPath(LanceFinalizationRole.PRODUCER), "test", HexFormat.of().parseHex(digest));
        var expected = new LanceCompactionFinalJoin(invocation.invocationId(), digest,
                new LanceCompactionFinalWorkerLease.Target("worker-1", manager.workerExecutionIdentity()),
                new LanceCompactionFinalJoin.PhysicalReads(8, 8, 1, 0, 0),
                new LanceCompactionFinalJoin.Frozen(
                        new LanceCompactionFinalJoin.Metadata("s3://bucket/table/manifest", 4, intent),
                        new LanceCompactionFinalJoin.Metadata("s3://bucket/table/txn", 4, digest)));
        worker.installOriginalLanceFinalization(new LanceFinalizationResource((peer, locator) -> {
            assertThat(peer.getSubjectX500Principal().getName()).isEqualTo("CN=client");
            locator.requireOriginal(LanceFinalizationRole.PRODUCER, invocation);
            return expected;
        }, 1));
        worker.start();
        var content = new ByteArrayOutputStream();
        LanceCompactionFinalCommand.from(LanceFinalizationRole.PRODUCER, invocation).writeTo(content);
        var request = HttpRequest.newBuilder(URI.create("https://localhost:" + worker.getCopyTaskTlsPort()
                        + LanceCompactionFinalCommand.PATH)).timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json").header("X-Internal-Auth", "test-secret")
                .POST(HttpRequest.BodyPublishers.ofByteArray(content.toByteArray())).build();
        var client = HttpClient.newBuilder().sslContext(PemMutualTls.context(certs.clientCert(),
                certs.clientKey(), certs.ca())).build();
        var secure = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
        assertThat(secure.statusCode()).isEqualTo(200);
        try (var body = secure.body()) {
            assertThat(LanceCompactionFinalReply.decode(body, LanceFinalizationRole.PRODUCER)).isEqualTo(expected);
        }
        var plainRequest = HttpRequest.newBuilder(URI.create("http://localhost:" + worker.getPort()
                        + LanceCompactionFinalCommand.PATH)).timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json").header("X-Internal-Auth", "test-secret")
                .POST(HttpRequest.BodyPublishers.ofByteArray(content.toByteArray())).build();
        assertThat(HttpClient.newHttpClient().send(plainRequest, HttpResponse.BodyHandlers.discarding()).statusCode())
                .isEqualTo(403);
    }

    @Test
    void joinedLanceObserverReplyUsesOnlyReadOnlyMutualTlsAction() throws Exception {
        var certs = certificates();
        worker = new WorkerHttpServer(new WorkerHttpServer.WorkerHttpConfig(
                0, "localhost", 0, "test-secret", "grpc",
                new WorkerHttpServer.CopyTaskTls(certs.serverCert(), certs.serverKey(), certs.ca())),
                manager, TestExchangeTransport.INSTANCE);
        var intent = "1".repeat(64);
        var digest = "2".repeat(64);
        var invocation = new SourcePrepareInvocation(new UUID(1, 1).toString(), intent, "a".repeat(32),
                LanceCompactionFinalCommand.pageIndex(LanceFinalizationRole.OBSERVER),
                LanceCompactionFinalCommand.afterPath(LanceFinalizationRole.OBSERVER), "test", HexFormat.of().parseHex(digest));
        var observed = new LanceCompactionVerifiedClosure.Observed(2, 1, 1, intent, digest, intent, digest, List.of(),
                List.of(new CatalogObjectMembership.Required("s3://bucket/table/data/new.lance", 1)));
        var expected = new LanceCompactionFinalJoin(invocation.invocationId(), digest,
                new LanceCompactionFinalWorkerLease.Target("worker-1", manager.workerExecutionIdentity()),
                new LanceCompactionFinalJoin.PhysicalReads(8, 8, 1, 0, 0),
                new LanceCompactionFinalJoin.Observation(observed));
        worker.installOriginalLanceFinalization(new LanceFinalizationResource(new LanceFinalizationHandler() {
            @Override public LanceCompactionFinalJoin execute(X509Certificate peer, LanceCompactionFinalCommand locator) {
                throw new AssertionError("Read-only reply must not dispatch any task");
            }

            @Override public Optional<LanceCompactionFinalJoin> reopenReply(X509Certificate peer,
                    LanceCompactionFinalCommand locator) {
                assertThat(peer.getSubjectX500Principal().getName()).isEqualTo("CN=client");
                if (!locator.invocationId().equals(invocation.invocationId())) return Optional.empty();
                locator.requireOriginal(LanceFinalizationRole.OBSERVER, invocation);
                return Optional.of(expected);
            }
        }, 1));
        worker.start();
        var path = LanceCompactionFinalCommand.PATH + LanceCompactionFinalCommand.REPLY_SUFFIX;
        var content = new ByteArrayOutputStream();
        LanceCompactionFinalCommand.from(LanceFinalizationRole.OBSERVER, invocation).writeTo(content);
        var secure = HttpRequest.newBuilder(URI.create("https://localhost:" + worker.getCopyTaskTlsPort() + path))
                .header("Content-Type", "application/json").header("X-Internal-Auth", "test-secret")
                .POST(HttpRequest.BodyPublishers.ofByteArray(content.toByteArray())).build();
        var client = HttpClient.newBuilder().sslContext(PemMutualTls.context(certs.clientCert(),
                certs.clientKey(), certs.ca())).build();
        var response = client.send(secure, HttpResponse.BodyHandlers.ofInputStream());
        assertThat(response.statusCode()).isEqualTo(200);
        try (var body = response.body()) {
            assertThat(LanceCompactionFinalReply.decode(body, LanceFinalizationRole.OBSERVER)).isEqualTo(expected);
        }
        var missing = new LanceCompactionFinalCommand(1, LanceFinalizationRole.OBSERVER, new UUID(1, 1), intent,
                "b".repeat(32), digest);
        var missingContent = new ByteArrayOutputStream();
        missing.writeTo(missingContent);
        var unavailable = HttpRequest.newBuilder(secure.uri())
                .header("Content-Type", "application/json").header("X-Internal-Auth", "test-secret")
                .POST(HttpRequest.BodyPublishers.ofByteArray(missingContent.toByteArray())).build();
        assertThat(client.send(unavailable, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(404);
        var plain = HttpRequest.newBuilder(URI.create("http://localhost:" + worker.getPort() + path))
                .header("Content-Type", "application/json").header("X-Internal-Auth", "test-secret")
                .POST(HttpRequest.BodyPublishers.ofByteArray(content.toByteArray())).build();
        assertThat(HttpClient.newHttpClient().send(plain, HttpResponse.BodyHandlers.discarding()).statusCode())
                .isEqualTo(403);
    }

    @Test
    void rejectsMissingSecureEndpointBeforeSendingTicket() {
        dispatcher = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(),
                new NoOpTracingProvider(), "test-secret");
        assertThatThrownBy(() -> dispatcher.dispatch(copyTask(), workerInfo(1, 0)))
                .rootCause().hasMessageContaining("registered mTLS port");
    }

    @Test
    void unboundCopyInputCannotReachTransportWithoutDurableAuthority() {
        dispatcher = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(),
                new NoOpTracingProvider(), "test-secret");
        var split = org.pangrova.protocol.v2.DataSplit.newBuilder().setConnectorId("copy")
                .setSourceId("query-owned-frozen-source").setSplitId("file-one");
        var pending = SubmitTaskRequest.from(CanonicalTaskRequestTestFixture.builder(
                "task-42", "query-7", 0, 0, TaskKind.TASK_KIND_READ, new byte[] {1}).addSplits(split).build());
        assertThatThrownBy(() -> dispatcher.dispatch(pending, workerInfo(1, 0)))
                .rootCause().hasMessageContaining("frozen source admission is not wired");
        assertThatThrownBy(() -> dispatcher.dispatchAsync(pending, workerInfo(1, 0)))
                .hasMessageContaining("frozen source admission is not wired");
    }

    private WorkerInfo workerInfo(int httpPort, int tlsPort) {
        return new WorkerInfo("worker-1", "localhost", httpPort, 0, 0,
                HealthState.ACTIVE, MemoryPressure.NONE, 0.0, 0,
                1024L * 1024 * 1024, Instant.now(), 0.0, null, 2,
                null, List.of(), null, TestWorkerInfoBuilder.canonicalInventory(), tlsPort,
                manager.workerExecutionIdentity());
    }

    private SubmitTaskRequest copyTask() {
        var scope = new CopySourceReadHttp.Scope("tenant", "test-user", "incoming",
                "f92e704f-2443-4d3a-a496-cd6507dd97db", 1,
                "s3://incoming/file.parquet", "s3://managed/copy", "a".repeat(64),
                "query-7", "task-42", "coordinator", "test", 1, 1,
                4_102_444_800_000L);
        var canonical = CanonicalTaskRequestTestFixture.builder("task-42", "query-7", 0, 0,
                        TaskKind.TASK_KIND_WRITE, new byte[] {1})
                .setCopySourceStagingCommandSha256(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(scope.commandSha256()))))
                .setResourceGrant(StageResourceGrant.newBuilder()
                        .setGrantId("task-42:grant").setCpuSlots(1)
                        .setNativeMemoryBytes(64L * 1024 * 1024))
                .build();
        var bound = canonical.toBuilder();
        bound.getAttemptBuilder().setWorkerExecutionIdentity(manager.workerExecutionIdentity().toProto());
        return SubmitTaskRequest.from(bound.build(),
                new CopySourceReadHttp.RedeemRequest("n".repeat(43), scope));
    }

    private Certificates certificates() throws Exception {
        Path ca = directory.resolve("ca.pem");
        Path caKey = directory.resolve("ca.key");
        run("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                "-keyout", caKey.toString(), "-out", ca.toString(),
                "-subj", "/CN=Pangrova test CA", "-days", "1");
        Path server = issue("server", ca, caKey, "subjectAltName=DNS:localhost");
        Path client = issue("client", ca, caKey, "extendedKeyUsage=clientAuth");
        return new Certificates(ca, server, directory.resolve("server.key"),
                client, directory.resolve("client.key"));
    }

    private Path issue(String name, Path ca, Path caKey, String extension) throws Exception {
        Path key = directory.resolve(name + ".key");
        Path csr = directory.resolve(name + ".csr");
        Path cert = directory.resolve(name + ".pem");
        run("openssl", "genpkey", "-algorithm", "RSA", "-out", key.toString(),
                "-pkeyopt", "rsa_keygen_bits:2048");
        run("openssl", "req", "-new", "-key", key.toString(), "-out", csr.toString(),
                "-subj", "/CN=" + name);
        Path ext = directory.resolve(name + ".ext");
        Files.writeString(ext, extension + System.lineSeparator());
        run("openssl", "x509", "-req", "-in", csr.toString(), "-CA", ca.toString(),
                "-CAkey", caKey.toString(), "-CAcreateserial", "-out", cert.toString(),
                "-days", "1", "-extfile", ext.toString());
        return cert;
    }

    private static void run(String... command) throws Exception {
        Process process = new ProcessBuilder(List.of(command)).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes());
        if (process.waitFor() != 0) throw new IllegalStateException(output);
    }

    private record Certificates(Path ca, Path serverCert, Path serverKey,
                                Path clientCert, Path clientKey) {}
}
