package org.pangrova.testing.integration.catalog;

import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import com.sun.net.httpserver.HttpServer;
import org.pangrova.observability.noop.NoOpMetricsProvider;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.transport.http.tls.PemMutualTls;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.dataset.NativeDatasetControlService;
import org.pangrova.worker.dataset.NativeScalarIndexControl;
import org.pangrova.worker.dataset.NativeScalarIndexReadControl;
import org.pangrova.worker.function.NativeFunctionConfig;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.resource.ResourceManager;
import org.pangrova.worker.resource.spill.SpillManager;
import org.pangrova.worker.resource.thread.ThreadBudgetTracker;
import org.pangrova.worker.task.TaskLifecycleMetrics;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.TaskManagerContext;
import org.pangrova.worker.task.memory.MemoryRefs;
import org.pangrova.worker.task.report.RemoteTaskStatusReporter;
import org.pangrova.worker.write.NativeWriteExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

/** Existing Native control service using real process-local ownership and the original mTLS callback. */
public final class ScalarIndexNativeWorkerFixture implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(ScalarIndexNativeWorkerFixture.class);
    private final HttpServer server;
    private NativeDatasetControlService service;
    private boolean closed;

    ScalarIndexNativeWorkerFixture() throws Exception {
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 8);
    }

    URI endpoint() {
        return URI.create("http://localhost:" + server.getAddress().getPort() + "/v1/native-dataset/control");
    }

    void start(String workerId, TaskManager tasks, WorkerCatalogRuntime catalogs,
            RemoteTaskStatusReporter reporter, String secret) {
        start(workerId, tasks, catalogs, reporter, secret, false, 1);
    }

    /** Install only on the actual private selected-read qualification process. */
    void start(String workerId, TaskManager tasks, WorkerCatalogRuntime catalogs,
            RemoteTaskStatusReporter reporter, String secret, boolean qualifiedRead, int segments) {
        start(workerId, tasks, catalogs, reporter, secret, qualifiedRead, segments, false);
    }

    void start(String workerId, TaskManager tasks, WorkerCatalogRuntime catalogs,
            RemoteTaskStatusReporter reporter, String secret, boolean qualifiedRead, int segments, boolean residual) {
        var memory = NativeRuntime.activeAllocationListener();
        var actual = NativeCapabilityLoader.loadInventory().inventory();
        var role = qualifiedRead ? org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole.BUILD
                : org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole.INDEPENDENT_OBSERVE;
        var scalarQualification = new org.pangrova.protocol.catalog.LanceScalarIndexWorkerQualification(
                role, "a".repeat(64), org.pangrova.common.crypto.Sha256Digests.sha256Hex(actual.toByteArray()),
                segments, residual
                        ? org.pangrova.protocol.catalog.enums.LanceScalarIndexIdentityMode.SDK_ASSIGNED_RESIDUAL
                        : segments == 3 ? org.pangrova.protocol.catalog.enums.LanceScalarIndexIdentityMode.SDK_ASSIGNED
                        : org.pangrova.protocol.catalog.enums.LanceScalarIndexIdentityMode.RESERVED,
                org.pangrova.common.enums.StorageType.S3);
        var scalar = new NativeScalarIndexControl(workerId, tasks, catalogs, memory,
                reporter.scalarIndexProof().orElseThrow(), scalarQualification, actual);
        var profile = residual ? NativeScalarIndexReadProfile.EXACT_TWO_RESIDUAL
                : segments == 1 ? org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile.SINGLE
                : org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile.EXACT_TWO;
        var readQualification = new org.pangrova.protocol.catalog.LanceScalarIndexReadQualification(
                "b".repeat(64), org.pangrova.common.crypto.Sha256Digests.sha256Hex(actual.toByteArray()), profile);
        var read = qualifiedRead && segments != 3
                ? new NativeScalarIndexReadControl(workerId, tasks, catalogs, memory, reporter.scalarIndexProof(),
                        readQualification, actual)
                : null;
        service = new NativeDatasetControlService(tasks, catalogs, memory, null, scalar, read);
        serve(secret);
    }

    /** Installs the independently qualified actual official profile on this isolated registered process. */
    void startOfficial(String workerId, TaskManager tasks, WorkerCatalogRuntime catalogs,
            RemoteTaskStatusReporter reporter, String secret, org.pangrova.protocol.v2.LanceOfficialIndexSpec spec) {
        var memory = NativeRuntime.activeAllocationListener();
        var official = new org.pangrova.worker.dataset.NativeOfficialIndexControl(workerId, tasks, catalogs, memory,
                reporter.officialIndexProof().orElseThrow(), spec::equals, spec::equals);
        var read = new org.pangrova.worker.dataset.NativeOfficialIndexReadControl(workerId, tasks, catalogs, memory,
                spec::equals);
        service = new NativeDatasetControlService(tasks, catalogs, memory, null, null, null, null, official, read);
        serve(secret);
    }

    private void serve(String secret) {
        server.createContext("/v1/native-dataset/control", exchange -> {
            try (exchange) {
                if (!"POST".equals(exchange.getRequestMethod())
                        || !secret.equals(exchange.getRequestHeaders().getFirst("X-Internal-Auth"))) {
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                var response = service.execute(exchange.getRequestBody());
                exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            } catch (RuntimeException | java.io.IOException failure) {
                // The original client regards a closed incomplete response as an unknown outcome.
                LOG.error("Original Native control fixture failed", failure);
            }
        });
        server.start();
    }

    @Override public void close() {
        if (closed) return;
        closed = true;
        server.stop(0);
        if (service != null) service.close();
    }

    static void writeProperties(Path destination, Properties properties) throws Exception {
        var staging = destination.resolveSibling(destination.getFileName() + ".tmp");
        try (var output = Files.newOutputStream(staging)) {
            properties.store(output, null);
        }
        Files.move(staging, destination, StandardCopyOption.ATOMIC_MOVE);
    }

    static Properties readProperties(Path file) throws Exception {
        var properties = new Properties();
        try (var input = Files.newInputStream(file)) {
            properties.load(input);
        }
        return properties;
    }

    static void await(Path path, Duration limit, Process process) throws Exception {
        org.awaitility.Awaitility.await("Original independent Worker " + path.getFileName())
                .atMost(limit).pollInterval(Duration.ofMillis(50)).until(() -> {
                    if (Files.isRegularFile(path)) return true;
                    if (process != null && !process.isAlive()) {
                        throw new IllegalStateException("Original independent Worker exited");
                    }
                    return false;
                });
    }

    /** Separate actual native Worker JVM; no second identity is manufactured inside the producer process. */
    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[0]);
        String workerId = args[1];
        try (var nativeWorker = new ActualNativeTaskFixture(NativeFunctionConfig.DISABLED,
                    directory.resolve("native-admission"), Files.createDirectory(directory.resolve("native-spill")));
                var worker = new ScalarIndexNativeWorkerFixture()) {
            var process = nativeWorker.admissionIncarnation().identity();
            var readiness = new Properties();
            readiness.setProperty("worker", workerId);
            readiness.setProperty("domain", process.ownershipDomainId());
            readiness.setProperty("incarnation", process.incarnationId());
            readiness.setProperty("endpoint", worker.endpoint().toString());
            readiness.setProperty("inventory", CapabilityInventoryCodec.encode(
                    NativeCapabilityLoader.loadInventory().inventory()));
            readiness.setProperty("resultPort", Integer.toString(nativeWorker.resultPort()));
            writeProperties(directory.resolve("identity.properties"), readiness);
            await(directory.resolve("proof.properties"), Duration.ofMinutes(2), null);
            var proof = readProperties(directory.resolve("proof.properties"));
            var tls = PemMutualTls.context(Path.of(proof.getProperty("certificate")),
                    Path.of(proof.getProperty("key")), Path.of(proof.getProperty("trust")));
            String origin = proof.getProperty("origin");
            var catalogs = WorkerCatalogRuntime.discover(args[2], args[3],
                    ScalarIndexNativeWorkerFixture.class.getClassLoader(), Optional.empty(), true);
            try (var writer = new NativeWriteExecutor(catalogs);
                    var reporter = new RemoteTaskStatusReporter(origin, new NoOpTracingProvider(),
                            new NoOpMetricsProvider(), "fixture-task-service", tls)) {
                reporter.installFileTransport(origin, tls);
                NativeRuntime.nativeRegisterWriter(writer);
                var resources = new ResourceManager(nativeWorker.arbitrator(), new ThreadBudgetTracker(4, 2, 1),
                        new SpillManager());
                try (var manager = new TaskManager(new TaskManagerContext(reporter, nativeWorker.executor(),
                        new MemoryRefs(resources, nativeWorker.nodePool(), null), nativeWorker.transports(),
                        Executors.newSingleThreadExecutor()), workerId,
                        nativeWorker.admissionIncarnation(), TaskLifecycleMetrics.disabled())) {
                    manager.requireControlEpochHandshake();
                    manager.observeControlEpoch(1);
                    if (args.length == 8 && "scalar".equals(args[5])) {
                        worker.start(workerId, manager, catalogs, reporter, args[4], false,
                                Integer.parseInt(args[6]), Boolean.parseBoolean(args[7]));
                    } else if (args.length == 6) {
                        worker.startOfficial(workerId, manager, catalogs, reporter, args[4],
                                OfficialIndexTestSource.spec(Boolean.parseBoolean(args[5])));
                    } else {
                        worker.start(workerId, manager, catalogs, reporter, args[4]);
                    }
                    Files.createFile(directory.resolve("running"));
                    await(directory.resolve("stop"), Duration.ofMinutes(8), null);
                    worker.close();
                }
            }
            assertThat(Files.isRegularFile(directory.resolve("stop"))).isTrue();
        }
    }
}
