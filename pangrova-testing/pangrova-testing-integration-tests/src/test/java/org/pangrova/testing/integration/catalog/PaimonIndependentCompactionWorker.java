package org.pangrova.testing.integration.catalog;

import com.sun.net.httpserver.HttpServer;
import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.paimon.PaimonWorkerCompactionResources;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.oss.blob.OssObjectStoreAccessorProvider;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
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
import org.postgresql.ds.PGSimpleDataSource;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;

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
        collector.start();
        Process process = null;
        try {
            String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            var args = directory.resolve("worker.args");
            String tls = provider == StorageType.S3
                    ? "-Djavax.net.ssl.trustStore=" + quote(trust.toString()) + "\n"
                        + "-Djavax.net.ssl.trustStoreType=JKS\n-Djavax.net.ssl.trustStorePassword=test-fixture\n"
                    : "";
            Files.writeString(args, tls + "-Xmx1g\n-cp\n" + quote(cp) + "\n" + WorkerProcess.class.getName() + "\n"
                    + quote(directory.toString()) + "\n" + collector.getAddress().getPort() + "\n"
                    + provider.name() + "\n" + quote(trust.toString()) + "\n");
            var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "@" + args).redirectErrorStream(true).redirectOutput(directory.resolve("worker.log").toFile());
            // Only isolated test database credentials, never serving deployment credentials.
            var fixture = db.unwrap(PGSimpleDataSource.class);
            builder.environment().put("PANGROVA_TEST_PG_URL", fixture.getURL());
            builder.environment().put("PANGROVA_TEST_PG_USER", fixture.getUser());
            if (fixture.getPassword() != null) {
                builder.environment().put("PANGROVA_TEST_PG_PASSWORD", fixture.getPassword());
            }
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

        /** Opens the fixture-owned database and object SDK resources from the persisted declaration. */
        public static void main(String[] args) throws Exception {
            Path directory = Path.of(args[0]);
            var provider = StorageType.valueOf(args[2]);
            var db = new PGSimpleDataSource();
            db.setURL(System.getenv("PANGROVA_TEST_PG_URL"));
            db.setUser(System.getenv("PANGROVA_TEST_PG_USER"));
            db.setPassword(System.getenv("PANGROVA_TEST_PG_PASSWORD"));
            String secret = System.getenv("PANGROVA_TEST_HTTP_SECRET");
            var descriptor = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor("lake").orElseThrow();
            var deployment = new SourceCatalogDeployment("lake", descriptor.incarnationId(), 1);
            var declaration = new SourceCatalogDeclaration(deployment, descriptor.provider(), descriptor.properties(),
                    descriptor.allowedTenants());
            var authority = new JdbcPaimonCompactionAuthority(db, deployment);
            var tls = provider == StorageType.OSS ? TestHttpsEndpoint.trustContext(Path.of(args[3])) : null;
            var resolved = new PaimonWorkerCompactionResources(declaration, "tenant", declaration.properties(),
                    authority, Files.createDirectory(directory.resolve("drafts")), FILE_LIMIT, SPOOL_LIMIT,
                    profile -> {
                        if (profile.type() != provider) throw new IllegalArgumentException("Unexpected fixture provider");
                        return objectProvider(profile.type(), tls);
                    });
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
            }
        }

        private static ObjectStoreAccessorProvider objectProvider(StorageType type, javax.net.ssl.SSLContext tls) {
            return switch (type) {
                case S3 -> new S3ObjectStoreAccessorProvider(
                        software.amazon.awssdk.auth.credentials.StaticCredentialsProvider.create(
                                AwsBasicCredentials.create("fixture", "fixture")));
                case OSS -> new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("fixture", "fixture"), tls);
                default -> throw new IllegalArgumentException("Unexpected fixture provider");
            };
        }
    }
}
