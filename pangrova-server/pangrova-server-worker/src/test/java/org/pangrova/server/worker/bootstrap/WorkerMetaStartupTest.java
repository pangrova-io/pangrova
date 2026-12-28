package org.pangrova.server.worker.bootstrap;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.protocol.meta.v1.ResolveScopeRouteRequest;
import org.pangrova.protocol.meta.v1.ResolveScopeRouteResponse;
import org.pangrova.protocol.meta.v1.RootDirectoryReadServiceGrpc;
import org.pangrova.security.audit.LoggingAuditEventWriter;
import org.pangrova.server.bootstrap.MetaEnrollmentReadiness;
import org.pangrova.server.bootstrap.ServerProcessShutdown;
import org.pangrova.server.worker.embedding.EmbeddedWorker;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the actual Worker composition through its first authenticated route read, before Native startup. */
final class WorkerMetaStartupTest {
    private static final String WORKER_CERT = "meta.client.worker.certificate-chain";
    private static final String WORKER_KEY = "meta.client.worker.private-key";
    private static final String READY = "meta.client.worker.enrollment-ready-directory";
    private static final String ADMISSION = "worker.admission.state-directory";

    @Test
    void noMetaKeysLeaveTheMembershipOwnerUnselected() {
        var configuration = settings(Map.of());
        var bootstrap = new WorkerBootstrap(EmbeddedWorker.buildConfig(configuration, 18080),
                new LoggingAuditEventWriter());
        try {
            PangrovaWorkerMain.installConfiguredRoles(configuration, bootstrap, Optional.empty());
            bootstrap.configureMetaMembership(process -> {
                throw new AssertionError("Configuration must not start membership");
            });
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void partialMetaKeysCannotSelectHttpRegistration() {
        reject(Map.of("meta.client.port", "9876"), "meta.client.host");
        reject(Map.of(WORKER_KEY, "unused"), "meta.client.host");
        reject(Map.of("meta.client.host", "localhost"), "meta.client.port");
    }

    @Test
    void coordinatorCredentialsCannotStandInForWorkerCredentials(@TempDir Path directory) throws Exception {
        var file = Files.createFile(directory.resolve("service.pem"));
        var values = route(file);
        values.put("meta.client.certificate-chain", file.toString());
        values.put("meta.client.private-key", file.toString());
        reject(values, WORKER_CERT);
        values.put(WORKER_CERT, file.toString());
        reject(values, WORKER_KEY);
    }

    @Test
    void workerOnlyAndSharedConfigurationsInstallExactlyOneMembershipOwner(@TempDir Path directory)
            throws Exception {
        try (var tls = new TestTlsAuthority(directory)) {
            var worker = tls.issue("worker", "worker.example.test", false);
            var values = route(tls.root());
            values.put(WORKER_CERT, worker.certificateChain().toString());
            values.put(WORKER_KEY, worker.privateKey().toString());
            values.put(ADMISSION, directory.resolve("admission").toString());
            var incomplete = settings(values);
            var bootstrap = bootstrap(incomplete);
            try {
                assertThatThrownBy(() -> PangrovaWorkerMain.installConfiguredRoles(
                        incomplete, bootstrap, Optional.empty())).isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining(READY);
            } finally {
                bootstrap.shutdown();
            }
            values.put(READY, Files.createDirectory(directory.resolve("ready")).toRealPath().toString());
            var independent = settings(values);
            verifySelected(independent, PangrovaWorkerMain.buildBootstrapConfig(independent), true);
            var weak = new HashMap<>(independent.toMap());
            weak.put("worker.internal-auth-secret", "weak");
            var embedded = PangrovaConfiguration.fromYaml(weak);
            var rejected = bootstrap(embedded);
            try {
                assertThatThrownBy(() -> PangrovaWorkerMain.installConfiguredRoles(
                        embedded, rejected, Optional.empty())).isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("at least 32 bytes");
            } finally {
                rejected.shutdown();
            }
            var coordinator = tls.issue("coordinator", "coordinator.example.test", false);
            values.put("meta.client.certificate-chain", coordinator.certificateChain().toString());
            values.put("meta.client.private-key", coordinator.privateKey().toString());
            var shared = settings(values);
            var selected = MetaDeploymentSettings.selectWorker(shared).orElseThrow();
            assertThat(selected.leafSha256()).isEqualTo(digest(worker.certificateChain()));
            var deployment = selected.deployment();
            assertThat(deployment.certificateChain()).isEqualTo(worker.certificateChain());
            assertThat(deployment.privateKey()).isEqualTo(worker.privateKey());
            verifySelected(shared, EmbeddedWorker.buildConfig(shared, 18080), false);
            values.put(WORKER_KEY, coordinator.privateKey().toString());
            reject(values, "meta.client.private-key");
        }
    }

    @Test
    void workerCertificateCannotBeCopiedFromAnotherConfiguredRole(@TempDir Path directory) throws Exception {
        try (var tls = new TestTlsAuthority(directory)) {
            var worker = tls.issue("worker", "worker.example.test", false);
            var copy = Files.copy(worker.certificateChain(), directory.resolve("same-leaf.pem"));
            Files.write(copy, Files.readAllBytes(tls.root()), java.nio.file.StandardOpenOption.APPEND);
            var alternateKey = Files.copy(worker.privateKey(), directory.resolve("other-key.pem"));
            for (String role : List.of("meta.client.", "meta.client.authentication-issuer.",
                    "meta.client.query-journal-provider.")) {
                var values = route(tls.root());
                values.put(WORKER_CERT, worker.certificateChain().toString());
                values.put(WORKER_KEY, worker.privateKey().toString());
                values.put(role + "certificate-chain", copy.toString());
                values.put(role + "private-key", alternateKey.toString());
                reject(values, role + "certificate-chain");
            }
        }
    }

    @Test
    @Timeout(60)
    void freshEnrollmentOnlySynchronizesTheFirstAuthenticatedRootRead(@TempDir Path directory) throws Exception {
        try (var tls = new TestTlsAuthority(directory)) {
            var worker = tls.issue("worker", "worker.example.test", false);
            var endpoint = tls.issue("meta", "localhost", false);
            var ready = Files.createDirectory(directory.resolve("ready")).toRealPath();
            var admission = directory.resolve("admission");
            var ssl = GrpcSslContexts.forServer(endpoint.certificateChain().toFile(), endpoint.privateKey().toFile())
                    .trustManager(tls.root().toFile()).clientAuth(ClientAuth.REQUIRE).build();
            var root = new DenyingRoot();
            var server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).addService(root).build().start();
            try {
                var values = route(tls.root());
                values.put("meta.client.port", Integer.toString(server.getPort()));
                values.put("meta.client.peer-certificate-sha256", digest(endpoint.certificateChain()));
                values.put(WORKER_CERT, worker.certificateChain().toString());
                values.put(WORKER_KEY, worker.privateKey().toString());
                values.put(ADMISSION, admission.toString());
                values.put(READY, ready.toString());
                var configuration = settings(values);
                var leaf = digest(worker.certificateChain());
                var first = bootstrap(configuration);
                ProcessIncarnationStore.Identity original;
                try {
                    original = first.prepareLocalAdmissionIdentity();
                    assertThat(ProcessIncarnationStore.readPublishedIdentity(admission)).isEqualTo(original);
                    PangrovaWorkerMain.installConfiguredRoles(configuration, first, Optional.empty());
                    Files.createFile(marker(ready, original, leaf));
                    assertThatThrownBy(first::start).isInstanceOf(StatusRuntimeException.class)
                            .hasMessageContaining("PERMISSION_DENIED");
                    assertThat(root.scope.getAndSet(null)).isEqualTo("system/worker-registry/v1");
                    assertThat(first.isStarted()).isFalse();
                } finally {
                    first.shutdown();
                }

                var next = bootstrap(configuration);
                try {
                    var current = next.prepareLocalAdmissionIdentity();
                    assertThat(current.ownershipDomainId()).isEqualTo(original.ownershipDomainId());
                    assertThat(current.incarnationId()).isNotEqualTo(original.incarnationId());
                    Files.createFile(marker(ready, current, digest(endpoint.certificateChain())));
                    Files.writeString(marker(ready, current, leaf), "invalid");
                    PangrovaWorkerMain.installConfiguredRoles(configuration, next, Optional.empty());
                    assertThatThrownBy(next::start).isInstanceOf(IllegalStateException.class)
                            .hasCauseInstanceOf(IOException.class).hasRootCauseMessage(
                                    "Expected empty synchronization marker");
                    assertThat(root.scope.get()).isNull();
                } finally {
                    next.shutdown();
                }
                verifyInterrupted(configuration, admission);
                assertThat(root.scope.get()).isNull();
                verifyWaitingShutdown(configuration, admission);
                assertThat(root.scope.get()).isNull();
                var rotated = tls.issue("replacement", "worker.example.test", false);
                verifyRotatedCertificate(configuration, ready, worker, rotated);
                assertThat(root.scope.get()).isNull();
            } finally {
                assertThat(server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    private static void verifyWaitingShutdown(PangrovaConfiguration configuration, Path admission) throws Exception {
        var pending = new AtomicReference<ServerProcessShutdown>();
        try (var ready = new EnrollmentWait()) {
            var result = ready.startup.submit(() -> {
                var shutdown = new ServerProcessShutdown();
                pending.set(shutdown);
                try {
                    var worker = EmbeddedWorker.start(configuration, 18080);
                    shutdown.started(worker::close);
                    return false;
                } catch (RuntimeException | Error failure) {
                    shutdown.failed(failure);
                    assertThat(failure).isInstanceOf(IllegalStateException.class)
                            .hasCauseInstanceOf(InterruptedException.class);
                    return Thread.currentThread().isInterrupted();
                }
            });
            assertThat(ready.waiting.await(5, TimeUnit.SECONDS)).isTrue();
            var published = ProcessIncarnationStore.readPublishedIdentity(admission);
            pending.get().run();
            assertThat(result.get(5, TimeUnit.SECONDS)).isTrue();
            var replacement = ProcessIncarnationStore.open(admission);
            try {
                assertThat(replacement.isRetired(published)).isTrue();
            } finally {
                replacement.closeAfterDrain(() -> {});
            }
        }
    }

    private static final class EnrollmentWait extends AppenderBase<ILoggingEvent> implements AutoCloseable {
        private final Logger logger = (Logger) LoggerFactory.getLogger(MetaEnrollmentReadiness.class);
        private final ExecutorService startup =
                ManagedExecutorFactory.newSingleThreadExecutor("worker-enrollment-start");
        private final CountDownLatch waiting = new CountDownLatch(1);

        private EnrollmentWait() {
            start();
            logger.addAppender(this);
        }

        @Override
        protected void append(ILoggingEvent event) {
            if (event.getThreadName().startsWith("worker-enrollment-start")
                    && event.getMessage().startsWith("event=meta_enrollment_wait ")) {
                waiting.countDown();
            }
        }

        @Override
        public void close() throws InterruptedException {
            logger.detachAppender(this);
            stop();
            startup.shutdownNow();
            assertThat(startup.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static void verifyRotatedCertificate(PangrovaConfiguration configuration, Path ready,
            TestTlsAuthority.Identity worker, TestTlsAuthority.Identity rotated) throws Exception {
        var starting = bootstrap(configuration);
        try (var wait = new EnrollmentWait()) {
            var identity = starting.prepareLocalAdmissionIdentity();
            PangrovaWorkerMain.installConfiguredRoles(configuration, starting, Optional.empty());
            var selected = digest(worker.certificateChain());
            var result = wait.startup.submit(starting::start);
            assertThat(wait.waiting.await(5, TimeUnit.SECONDS)).isTrue();
            Files.copy(rotated.certificateChain(), worker.certificateChain(),
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            Files.copy(rotated.privateKey(), worker.privateKey(), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            Files.createFile(marker(ready, identity, selected));
            assertThatThrownBy(() -> result.get(20, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IllegalStateException.class)
                    .hasRootCauseMessage("Meta channel identity differs from the enrolled process");
        } finally {
            starting.shutdown();
        }
    }

    private static void verifyInterrupted(PangrovaConfiguration configuration, Path admission) {
        var interrupted = bootstrap(configuration);
        try {
            interrupted.prepareLocalAdmissionIdentity();
            PangrovaWorkerMain.installConfiguredRoles(configuration, interrupted, Optional.empty());
            Thread.currentThread().interrupt();
            assertThatThrownBy(interrupted::start).isInstanceOf(IllegalStateException.class)
                    .hasCauseInstanceOf(InterruptedException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
            interrupted.shutdown();
        }
        ProcessIncarnationStore.open(admission).closeAfterDrain(() -> {});
    }

    private static WorkerBootstrap bootstrap(PangrovaConfiguration configuration) {
        return new WorkerBootstrap(EmbeddedWorker.buildConfig(configuration, 18080), new LoggingAuditEventWriter());
    }

    private static Path marker(Path directory, ProcessIncarnationStore.Identity identity, String digest) {
        return directory.resolve(identity.ownershipDomainId() + "." + identity.incarnationId()
                + "." + digest + ".ready");
    }

    private static String digest(Path certificate) throws Exception {
        try (var input = Files.newInputStream(certificate)) {
            var leaf = CertificateFactory.getInstance("X.509").generateCertificate(input);
            return Sha256Digests.sha256Hex(leaf.getEncoded());
        }
    }

    private static final class DenyingRoot extends RootDirectoryReadServiceGrpc.RootDirectoryReadServiceImplBase {
        private final AtomicReference<String> scope = new AtomicReference<>();

        @Override
        public void resolveScopeRoute(ResolveScopeRouteRequest request, StreamObserver<ResolveScopeRouteResponse> out) {
            scope.set(request.getScopeId().toStringUtf8());
            out.onError(Status.PERMISSION_DENIED.asRuntimeException());
        }
    }

    private static void verifySelected(PangrovaConfiguration configuration, WorkerBootstrapConfig config,
            boolean prepareAdmission) {
        var bootstrap = new WorkerBootstrap(config, new LoggingAuditEventWriter());
        try {
            if (prepareAdmission) {
                bootstrap.prepareLocalAdmissionIdentity();
            }
            PangrovaWorkerMain.installConfiguredRoles(configuration, bootstrap, Optional.empty());
            assertThatThrownBy(() -> bootstrap.configureMetaMembership(process -> {
                throw new AssertionError("The membership owner cannot be replaced");
            })).isInstanceOf(IllegalStateException.class).hasMessage("Worker Meta membership already configured");
        } finally {
            bootstrap.shutdown();
        }
    }

    private static void reject(Map<String, String> values, String expectedSetting) {
        var configuration = settings(values);
        assertThatThrownBy(() -> EmbeddedWorker.start(configuration, 18080).close())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(expectedSetting);
    }

    private static PangrovaConfiguration settings(Map<String, String> options) {
        var values = new HashMap<>(options);
        values.put("worker.id", "meta-worker");
        values.put("worker.coordinator-url", "http://localhost:18080");
        values.put("worker.internal-auth-secret", "worker-startup-test-internal-auth-secret");
        return PangrovaConfiguration.fromYaml(values);
    }

    private static Map<String, String> route(Path ca) {
        var scope = "system/root-directory/v1".getBytes(StandardCharsets.US_ASCII);
        var route = new HashMap<>(Map.of("meta.client.host", "localhost", "meta.client.port", "9876",
                "meta.client.cluster-incarnation", "0102", "meta.client.group-id", "03",
                "meta.client.scope-id", HexFormat.of().formatHex(scope), "meta.client.owner-epoch", "1",
                "meta.client.directory-revision", "2", "meta.client.authority-epoch", "3",
                "meta.client.root-ca", ca.toString(), "meta.client.peer-certificate-sha256", "ab".repeat(32)));
        route.put("meta.client.tls-server-name", "localhost");
        return route;
    }
}
