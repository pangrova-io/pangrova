package org.pangrova.testing.integration.catalog;

import com.sun.net.httpserver.HttpServer;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.observability.noop.NoOpMetricsProvider;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCompactionAuthority;
import org.pangrova.protocol.http.TaskStatusAck;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.testing.testkit.TestExchangeTransport;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.worker.execution.CompositeTaskExecutor;
import org.pangrova.worker.execution.NativeTaskExecutor;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.maintenance.WorkerCompactionTaskBackend;
import org.pangrova.worker.resource.ResourceManager;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.RootMemoryPool;
import org.pangrova.worker.resource.spill.SpillManager;
import org.pangrova.worker.resource.tenant.TenantResourceTracker;
import org.pangrova.worker.resource.thread.ThreadBudgetTracker;
import org.pangrova.worker.task.TaskLifecycleMetrics;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.TaskManagerContext;
import org.pangrova.worker.task.TransportRefs;
import org.pangrova.worker.task.memory.MemoryRefs;
import org.pangrova.worker.task.report.RemoteTaskStatusReporter;
import org.pangrova.coordinator.query.statement.PaimonWorkerStageOperations;
import org.pangrova.persistence.workflow.postgresql.maintenance.JdbcCompactionWorkerAuthority;
import org.pangrova.protocol.catalog.PaimonStageExchange;
import org.pangrova.protocol.catalog.PaimonStageMessages;

import javax.sql.DataSource;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Real independent Worker JVM; the fixture owns its PG and TLS identities, not a Native registration. */
final class PaimonIndependentCompactionWorker implements AutoCloseable {
    private static final String WORKER_ID = "paimon-compact-worker";
    private static final long NODE_BYTES = 64L * 1024 * 1024;
    private static final long FILE_LIMIT = 16_000_000L;
    private static final long SPOOL_LIMIT = 128_000_000L;
    private static final Duration START_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration STAGE_TIMEOUT = Duration.ofSeconds(90);
    private static final Duration CHILD_TIMEOUT = Duration.ofSeconds(180);
    private static final Duration TRANSPORT_TIMEOUT = Duration.ofSeconds(15);
    private final Path directory;
    private final HttpServer collector;
    private final Process process;
    private final String secret;
    private final List<TaskStatusReport> reports;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final PaimonRetainedCompactionStageProbe.Endpoint endpoint;

    private PaimonIndependentCompactionWorker(Path directory, HttpServer collector, Process process,
            String secret, List<TaskStatusReport> reports, PaimonRetainedCompactionStageProbe.Endpoint endpoint) {
        this.directory = directory;
        this.collector = collector;
        this.process = process;
        this.secret = secret;
        this.reports = reports;
        this.endpoint = endpoint;
    }

    static PaimonIndependentCompactionWorker start(DataSource db, Path directory, Path trust, StorageType provider)
            throws Exception {
        Files.createDirectory(directory);
        String secret = UUID.randomUUID().toString();
        var reports = new CopyOnWriteArrayList<TaskStatusReport>();
        var collector = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 4);
        collector.createContext("/v1/task/status-report", exchange -> {
            try (exchange) {
                var report = TaskStatusWire.decode(exchange.getRequestBody().readAllBytes());
                reports.add(report);
                var ack = TaskStatusAck.newBuilder().setTaskId(report.taskId()).setSequence(report.reportSequence())
                        .setDirective(TaskStatusAck.Directive.CONTINUE).build().toByteArray();
                exchange.getResponseHeaders().set("Content-Type", TaskStatusWire.MEDIA_TYPE);
                exchange.sendResponseHeaders(HttpURLConnection.HTTP_OK, ack.length);
                exchange.getResponseBody().write(ack);
            }
        });
        var descriptor = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor("lake").orElseThrow();
        var deployment = new org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse(descriptor.name(),
                descriptor.provider(), descriptor.incarnationId(), descriptor.revision(), descriptor.properties(),
                descriptor.allowedTenants(), descriptor.storageContract());
        var expected = "/v1/internal/catalog-deployments/lake?incarnation=" + descriptor.incarnationId()
                + "&revision=" + descriptor.revision();
        collector.createContext("/v1/internal/catalog-deployments/", exchange -> {
            try (exchange) {
                if (!"GET".equals(exchange.getRequestMethod())
                        || !expected.equals(exchange.getRequestURI().toASCIIString())
                        || !("Bearer " + secret).equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                    exchange.sendResponseHeaders(HttpURLConnection.HTTP_FORBIDDEN, -1);
                    return;
                }
                var bytes = org.pangrova.common.json.JsonMapperFactory.writer().writeValueAsBytes(deployment);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(HttpURLConnection.HTTP_OK, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        var peer = new java.util.concurrent.atomic.AtomicReference<PaimonWorkerStageOperations.Peer>();
        String stageCredential = UUID.randomUUID().toString();
        mountStageAuthority(collector, db, peer, stageCredential);
        collector.start();
        Process process = null;
        try {
            String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            var args = directory.resolve("worker.args");
            var trustStore = trust;
            if (provider == StorageType.OSS) {
                trustStore = directory.resolve("oss-worker-trust.jks");
                TestHttpsEndpoint.writeTrustStore(trustStore, trust, "test-fixture".toCharArray());
            }
            String tls = "-Djavax.net.ssl.trustStore=" + quote(trustStore.toString()) + "\n"
                    + "-Djavax.net.ssl.trustStoreType=JKS\n-Djavax.net.ssl.trustStorePassword=test-fixture\n";
            Files.writeString(args, tls + "-Xmx1g\n-cp\n" + quote(cp) + "\n" + WorkerProcess.class.getName() + "\n"
                    + quote(directory.toString()) + "\n" + collector.getAddress().getPort() + "\n"
                    + "\n");
            var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "@" + args).redirectErrorStream(true).redirectOutput(directory.resolve("worker.log").toFile());
            builder.environment().put("PANGROVA_TEST_STAGE_CREDENTIAL", stageCredential);
            builder.environment().put("PANGROVA_TEST_HTTP_SECRET", secret);
            process = builder.start();
            Process started = process;
            var ready = directory.resolve("worker.ready");
            await().atMost(START_TIMEOUT).until(() -> Files.exists(ready) || !started.isAlive());
            assertThat(started.isAlive()).withFailMessage(() -> diagnostic(directory)).isTrue();
            var lines = Files.readAllLines(ready);
            assertThat(Long.parseLong(lines.get(3))).isEqualTo(started.pid())
                    .isNotEqualTo(ProcessHandle.current().pid());
            var identity = WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(lines.get(1))
                    .setIncarnationId(lines.get(2)).build();
            peer.set(new PaimonWorkerStageOperations.Peer(WORKER_ID, identity));
            var endpoint = new PaimonRetainedCompactionStageProbe.Endpoint(WORKER_ID, "127.0.0.1",
                    Integer.parseInt(lines.get(0)), identity);
            return new PaimonIndependentCompactionWorker(directory, collector, process, secret, reports, endpoint);
        } catch (Exception | Error failure) {
            if (process != null) {
                process.destroyForcibly();
                process.waitFor(TRANSPORT_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            }
            collector.stop(0);
            throw failure;
        }
    }

    private static void mountStageAuthority(HttpServer collector, DataSource db,
            java.util.concurrent.atomic.AtomicReference<PaimonWorkerStageOperations.Peer> peer, String stageCredential) {
        var stages = new PaimonWorkerStageOperations(new JdbcCompactionWorkerAuthority(db),
                revision -> new JdbcPaimonCompactionAuthority(db, revision)::openIssuedStage);
        collector.createContext(PaimonStageExchange.PATH, exchange -> {
            try (exchange) {
                if (!"POST".equals(exchange.getRequestMethod()) || peer.get() == null
                        || !("Bearer " + stageCredential).equals(exchange.getRequestHeaders().getFirst("Authorization"))
                        || !PaimonStageExchange.PATH.equals(exchange.getRequestURI().toASCIIString())) {
                    exchange.sendResponseHeaders(HttpURLConnection.HTTP_FORBIDDEN, -1);
                    return;
                }
                try {
                    var call = PaimonStageMessages.read(exchange.getRequestBody(), PaimonStageExchange.MAX_COMMAND_BYTES,
                            PaimonStageMessages.Call.class);
                    var reply = PaimonStageMessages.write(stages.execute(peer.get(), call),
                            PaimonStageExchange.MAX_REPLY_BYTES);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(HttpURLConnection.HTTP_OK, reply.length);
                    exchange.getResponseBody().write(reply);
                } catch (RuntimeException | java.io.IOException failure) {
                    exchange.sendResponseHeaders(HttpURLConnection.HTTP_CONFLICT, -1);
                }
            }
        });
    }

    PaimonRetainedCompactionStageProbe.Endpoint endpoint() {
        return endpoint;
    }

    void preflight(TaskRequest request) throws Exception {
        var probe = send("POST", "/compaction-preflight", request.toByteArray());
        assertThat(probe.statusCode()).withFailMessage(() -> diagnostic(directory))
                .isEqualTo(HttpURLConnection.HTTP_NO_CONTENT);
        assertThat(reports).isEmpty();
    }

    TaskReport stage(TaskRequest request) throws Exception {
        var submitted = send("POST", "", SubmitTaskRequest.from(request).encode());
        assertThat(submitted.statusCode()).withFailMessage(() -> diagnostic(directory))
                .isEqualTo(HttpURLConnection.HTTP_OK);
        await().atMost(STAGE_TIMEOUT).untilAsserted(() -> assertThat(reports)
                .withFailMessage(() -> diagnostic(directory))
                .anySatisfy(report -> assertThat(report.terminalEvidence()).isNotNull()));
        var actual = reports.stream().filter(report -> report.taskId().equals(request.getAttempt().getTaskId())
                && report.terminalEvidence() != null && report.terminalEvidence().report().hasCompactionStageReceipt())
                .findFirst().orElseThrow(() -> new AssertionError(diagnostic(directory)));
        assertThat(actual.workerId()).isEqualTo(endpoint.workerId());
        return actual.terminalEvidence().report();
    }

    byte[] drain(TaskRequest request) throws Exception {
        var response = send("DELETE", "/" + request.getAttempt().getTaskId(),
                CanonicalTaskAdmissionSeals.create(request).toByteArray());
        assertThat(response.statusCode()).withFailMessage(() -> diagnostic(directory))
                .isEqualTo(HttpURLConnection.HTTP_OK);
        return response.body();
    }

    private HttpResponse<byte[]> send(String method, String suffix, byte[] body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + endpoint.port() + "/v1/task" + suffix))
                .header("Content-Type", SubmitTaskRequest.MEDIA_TYPE).header("X-Internal-Auth", secret)
                .timeout(TRANSPORT_TIMEOUT).method(method, HttpRequest.BodyPublishers.ofByteArray(body)).build();
        return client.send(request, HttpResponse.BodyHandlers.ofByteArray());
    }

    @Override
    public void close() throws Exception {
        try {
            Files.writeString(directory.resolve("stop"), "stop");
            if (!process.waitFor(TRANSPORT_TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
                process.destroyForcibly();
                process.waitFor(TRANSPORT_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            }
            assertThat(process.exitValue()).withFailMessage(() -> diagnostic(directory)).isZero();
        } finally {
            collector.stop(0);
        }
    }

    private static String quote(String argument) {
        return "\"" + argument.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    private static String diagnostic(Path directory) {
        try {
            return Files.readString(directory.resolve("worker.log"));
        } catch (IOException failure) {
            return failure.toString();
        }
    }

    /** A separate actual Worker process. Its only qualified workload is the retained SDK stage. */
    public static final class WorkerProcess {
        private WorkerProcess() {}

        /** Opens only the issued-task HTTP control plane and provider SDK. The Worker receives no JDBC credentials. */
        public static void main(String[] args) throws Exception {
            Path directory = Path.of(args[0]);
            String secret = System.getenv("PANGROVA_TEST_HTTP_SECRET");
            var catalogs = org.pangrova.worker.catalog.WorkerCatalogRuntime.discover(
                    "http://127.0.0.1:" + args[1], secret, WorkerProcess.class.getClassLoader());
            var stages = org.pangrova.worker.catalog.PaimonStageControlClient.forLoopbackTest(
                    URI.create("http://127.0.0.1:" + args[1]), System.getenv("PANGROVA_TEST_STAGE_CREDENTIAL"));
            var resolved = catalogs.compactionResources(org.pangrova.protocol.catalog.PaimonCatalogFormat.class,
                    (declaration, tenant) -> stages.access(declaration),
                    Files.createDirectory(directory.resolve("drafts")), FILE_LIMIT, SPOOL_LIMIT);
            var node = new RootMemoryPool("paimon", NODE_BYTES).createNodePool(WORKER_ID, NODE_BYTES);
            var resources = new ResourceManager(new MemoryArbitrator(NODE_BYTES, 0, new TenantResourceTracker()),
                    new ThreadBudgetTracker(8, 4, 2), new SpillManager());
            var incarnation = ProcessIncarnationStore.open(directory.resolve("worker-admission"));
            var backend = new WorkerCompactionTaskBackend(resolved, 1, 1);
            var executor = new CompositeTaskExecutor(new NativeTaskExecutor(), List.of(backend));
            var reporter = new RemoteTaskStatusReporter("http://127.0.0.1:" + args[1],
                    new NoOpTracingProvider(), new NoOpMetricsProvider(), secret);
            var manager = new TaskManager(new TaskManagerContext(reporter, executor,
                    new MemoryRefs(resources, node, null),
                    new TransportRefs(null, null, TestExchangeTransport.INSTANCE),
                    Executors.newSingleThreadExecutor()), WORKER_ID, 0.0, incarnation,
                    TaskLifecycleMetrics.disabled());
            manager.requireControlEpochHandshake();
            manager.observeControlEpoch(1);
            var server = new WorkerHttpServer(new WorkerHttpServer.WorkerHttpConfig(0, "127.0.0.1", 0, secret)
                    .withBindHost("127.0.0.1"), manager, TestExchangeTransport.INSTANCE);
            server.start();
            try {
                var identity = manager.workerExecutionIdentity();
                Path pending = directory.resolve("worker.pending");
                Files.writeString(pending, server.getPort() + "\n" + identity.admissionDomainId()
                        + "\n" + identity.incarnationId() + "\n" + ProcessHandle.current().pid());
                Files.move(pending, directory.resolve("worker.ready"), StandardCopyOption.ATOMIC_MOVE);
                await().atMost(CHILD_TIMEOUT).until(() -> Files.exists(directory.resolve("stop")));
            } finally {
                server.stop();
                incarnation.closeAfterDrain(manager::close);
                reporter.close();
                catalogs.close();
            }
        }

    }
}
