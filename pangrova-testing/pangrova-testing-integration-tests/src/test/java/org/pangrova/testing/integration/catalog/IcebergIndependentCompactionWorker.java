package org.pangrova.testing.integration.catalog;

import com.sun.net.httpserver.HttpServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.IcebergConnectorFactory;
import org.pangrova.observability.noop.NoOpMetricsProvider;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.protocol.http.TaskStatusAck;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.testing.testkit.TestExchangeTransport;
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
import org.pangrova.worker.task.TenantExecutionQuotaEnforcer;
import org.pangrova.worker.task.TransportRefs;
import org.pangrova.worker.task.memory.MemoryRefs;
import org.pangrova.worker.task.report.RemoteTaskStatusReporter;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A genuine independent Worker JVM over the production task HTTP/SDK compaction
 * backend. Its fixture resource is restricted to one ordinary SDK table.
 * No Native inventory or production retained-storage authority is installed.
 */
final class IcebergIndependentCompactionWorker implements AutoCloseable {
    static final String WORKER = "iceberg-compaction-worker";
    static final long MIB = 1024L * 1024;
    static final long TARGET_BYTES = 2 * MIB;
    private static final long NODE_BYTES = 64 * MIB;
    private static final Duration TRANSPORT_TIMEOUT = Duration.ofSeconds(15);

    private final Path directory;
    private final HttpServer collector;
    private final Process process;
    private final String secret;
    private final List<TaskStatusReport> reports;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final Endpoint endpoint;

    record Endpoint(int port, WorkerExecutionIdentity identity) {}

    private IcebergIndependentCompactionWorker(Path directory, HttpServer collector, Process process,
            String secret, List<TaskStatusReport> reports, Endpoint endpoint) {
        this.directory = directory;
        this.collector = collector;
        this.process = process;
        this.secret = secret;
        this.reports = reports;
        this.endpoint = endpoint;
    }

    static IcebergIndependentCompactionWorker start(Path directory, Path warehouse, String tableLocation,
            CatalogExecutionBinding catalog) throws Exception {
        return start(directory, warehouse.toString(), tableLocation, catalog, Optional.empty());
    }

    static IcebergIndependentCompactionWorker startScoped(Path directory, Map<String, String> properties,
            Path trust, String tableLocation, CatalogExecutionBinding catalog) throws Exception {
        return start(directory, properties.get("warehouse"), tableLocation, catalog,
                Optional.of(new ScopedFixture(properties, trust)));
    }

    private record ScopedFixture(Map<String, String> properties, Path trust) {}

    private static IcebergIndependentCompactionWorker start(Path directory, String warehouse, String tableLocation,
            CatalogExecutionBinding catalog, Optional<ScopedFixture> scoped) throws Exception {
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
                exchange.sendResponseHeaders(200, ack.length);
                exchange.getResponseBody().write(ack);
            }
        });
        collector.start();
        Process process = null;
        try {
            String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            var args = new ArrayList<String>();
            if (scoped.isPresent()) {
                var fixture = scoped.orElseThrow();
                args.add("-Djavax.net.ssl.trustStore=" + fixture.trust());
                args.add("-Djavax.net.ssl.trustStoreType=JKS");
                args.add("-Djavax.net.ssl.trustStorePassword=test-fixture");
                var properties = new Properties();
                properties.putAll(fixture.properties());
                try (var output = Files.newOutputStream(directory.resolve("catalog.properties"))) {
                    properties.store(output, "Isolated ordinary SDK fixture configuration");
                }
            }
            args.addAll(List.of("-Xmx768m", "-cp", cp, WorkerProcess.class.getName(), directory.toString(),
                    warehouse, tableLocation, Base64.getEncoder().encodeToString(catalog.toByteArray()),
                    secret, Integer.toString(collector.getAddress().getPort())));
            var argfile = directory.resolve("worker.args");
            Files.write(argfile, args.stream().map(IcebergIndependentCompactionWorker::quote).toList());
            process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "@" + argfile).redirectErrorStream(true).redirectOutput(directory.resolve("worker.log").toFile())
                    .start();
            var child = process;
            Path ready = directory.resolve("worker.ready");
            await().atMost(Duration.ofSeconds(30)).until(() -> Files.exists(ready) || !child.isAlive());
            assertThat(child.isAlive()).withFailMessage(() -> diagnostic(directory)).isTrue();
            var values = Files.readAllLines(ready);
            var identity = WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(values.get(1))
                    .setIncarnationId(values.get(2)).build();
            assertThat(Long.parseLong(values.get(3))).isEqualTo(child.pid()).isNotEqualTo(ProcessHandle.current().pid());
            return new IcebergIndependentCompactionWorker(directory, collector, child, secret, reports,
                    new Endpoint(Integer.parseInt(values.get(0)), identity));
        } catch (Exception | Error failure) {
            if (process != null) process.destroyForcibly();
            collector.stop(0);
            throw failure;
        }
    }

    Endpoint endpoint() { return endpoint; }

    void preflight(TaskRequest request) throws Exception {
        var response = send("POST", "/compaction-preflight", request.toByteArray());
        assertThat(response.statusCode()).withFailMessage(() -> diagnostic(directory)).isEqualTo(204);
        assertThat(reports).noneMatch(report -> report.taskId().equals(request.getAttempt().getTaskId()));
    }

    TaskReport stage(TaskRequest request) throws Exception {
        var response = send("POST", "", SubmitTaskRequest.from(request).encode());
        assertThat(response.statusCode()).withFailMessage(() -> diagnostic(directory)).isEqualTo(200);
        String task = request.getAttempt().getTaskId();
        await().atMost(Duration.ofSeconds(60)).until(() -> reports.stream()
                .anyMatch(report -> report.taskId().equals(task) && report.terminalEvidence() != null));
        var report = reports.stream().filter(value -> value.taskId().equals(task) && value.terminalEvidence() != null)
                .findFirst().orElseThrow();
        assertThat(report.workerId()).isEqualTo(WORKER);
        return report.terminalEvidence().report();
    }

    byte[] drain(TaskRequest request) throws Exception {
        var response = send("DELETE", "/" + request.getAttempt().getTaskId(),
                CanonicalTaskAdmissionSeals.create(request).toByteArray());
        assertThat(response.statusCode()).withFailMessage(() -> diagnostic(directory)).isEqualTo(200);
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

    private static String quote(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    private static String diagnostic(Path directory) {
        try {
            return Files.readString(directory.resolve("worker.log"));
        } catch (IOException failure) {
            return failure.toString();
        }
    }

    /** Select the same ordinary-format maintenance factory in independent SDK catalog processes. */
    static CompactionMaintenance maintenance(Catalog sdk, String schema, String table,
            ConnectorMaintenanceRun run) {
        var metadata = new IcebergMetadata(sdk, "iceberg_local");
        var session = session(schema);
        var handle = metadata.getTableHandle(session, new SchemaTableName(schema, table));
        return metadata.compactionMaintenance(session, handle, run).orElseThrow();
    }

    private static ConnectorSession session(String schema) {
        return new ConnectorSession() {
            @Override public String getUser() { return "alice"; }
            @Override public Optional<String> getCatalog() { return Optional.of("iceberg_local"); }
            @Override public Optional<String> getSchema() { return Optional.of(schema); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant-a"); }
            @Override
            public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
                return Optional.empty();
            }
        };
    }

    record FixtureCatalog(Catalog catalog, Runnable shutdown) implements AutoCloseable {
        @Override public void close() { shutdown.run(); }
    }

    static FixtureCatalog localCatalog(Path warehouse) {
        var sdk = new HadoopCatalog(new Configuration(), warehouse.toString());
        return new FixtureCatalog(sdk, () -> {
            try {
                sdk.close();
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        });
    }

    static FixtureCatalog scopedCatalog(Map<String, String> properties) {
        var connector = new IcebergConnectorFactory().create("iceberg_local", properties, Optional::empty);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(session("compact_db"));
            return new FixtureCatalog(metadata.catalog(), connector::shutdown);
        } catch (RuntimeException | Error failure) {
            try {
                connector.shutdown();
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /** Pure fixture qualification; catalog access is restricted to the original ordinary test table. */
    private record LocalResources(Supplier<FixtureCatalog> openCatalog, String location, CatalogExecutionBinding catalog)
            implements CompactionWorkerResources {
        @Override
        public boolean supports(TaskRequest request, CompactionStageCodec.Work work) {
            return work.catalog().equals(catalog) && work.schemaName().equals("compact_db")
                    && work.tableName().equals("independent_items")
                    && work.attempt().plan().table().location().equals(location)
                    && request.getSecurity().getTenantId().equals("tenant-a");
        }

        @Override
        public Lease open(TaskRequest request, CompactionStageCodec.Work work) {
            if (!supports(request, work)) throw new IllegalStateException("Unqualified local Iceberg stage");
            var owner = openCatalog.get();
            try {
                var maintenance = maintenance(owner.catalog(), work.schemaName(), work.tableName(),
                        work.attempt().plan().run());
                return new Lease() {
                    private boolean closed;
                    @Override public void requireActive() {
                        if (closed) throw new IllegalStateException("Local SDK resource is closed");
                    }

                    @Override
                    public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable active) {
                        requireActive();
                        assertThat(attempt).isEqualTo(work.attempt());
                        return maintenance.stage(attempt, active);
                    }

                    @Override public void cancel() {
                        // This SDK stage runs on the Worker's own runner thread, which the Worker interrupts.
                        // The lease holds no provider-owned executor, so there is nothing else to stop.
                    }

                    @Override public void close() {
                        if (closed) return;
                        owner.close();
                        closed = true;
                    }
                };
            } catch (RuntimeException | Error failure) {
                try {
                    owner.close();
                } catch (RuntimeException cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }
    }

    /** The actual Worker process entrypoint for this test-only format resource. */
    public static final class WorkerProcess {
        private WorkerProcess() {}

        public static void main(String[] args) throws Exception {
            Path directory = Path.of(args[0]);
            var config = directory.resolve("catalog.properties");
            Supplier<FixtureCatalog> catalogOwner;
            if (Files.exists(config)) {
                var properties = new Properties();
                try (var input = Files.newInputStream(config)) {
                    properties.load(input);
                }
                var resolved = new HashMap<String, String>();
                properties.stringPropertyNames().forEach(key -> resolved.put(key, properties.getProperty(key)));
                catalogOwner = () -> scopedCatalog(resolved);
            } else {
                catalogOwner = () -> localCatalog(Path.of(args[1]));
            }
            var sdk = new LocalResources(catalogOwner, args[2],
                    CatalogExecutionBinding.parseFrom(Base64.getDecoder().decode(args[3])));
            String secret = args[4];
            String coordinator = "http://127.0.0.1:" + args[5];
            var node = new RootMemoryPool("iceberg-compact", NODE_BYTES).createNodePool(WORKER, NODE_BYTES);
            var tenants = new TenantResourceTracker();
            var arbitrator = new MemoryArbitrator(NODE_BYTES, 0, tenants);
            var resources = new ResourceManager(arbitrator, new ThreadBudgetTracker(8, 4, 2), new SpillManager());
            var incarnation = ProcessIncarnationStore.open(directory.resolve("worker-admission"));
            var backend = new WorkerCompactionTaskBackend(sdk, 1, 1);
            var executor = new CompositeTaskExecutor(new NativeTaskExecutor(), List.of(backend));
            var reporter = new RemoteTaskStatusReporter(coordinator, new NoOpTracingProvider(),
                    new NoOpMetricsProvider(), secret);
            var manager = new TaskManager(new TaskManagerContext(reporter, executor,
                    new MemoryRefs(resources, node, null), new TransportRefs(null, null, TestExchangeTransport.INSTANCE),
                    Executors.newSingleThreadExecutor()), WORKER, incarnation, TaskLifecycleMetrics.disabled());
            manager.setQuotaEnforcer(new TenantExecutionQuotaEnforcer(tenants));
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
                await().atMost(Duration.ofMinutes(3)).until(() -> Files.exists(directory.resolve("stop")));
            } finally {
                server.stop();
                incarnation.closeAfterDrain(manager::close);
                assertThat(node.getUsedBytes()).isZero();
                assertThat(arbitrator.getUsedMemory()).isZero();
                assertThat(tenants.getMemoryUsage("tenant-a")).isZero();
                reporter.close();
            }
        }
    }
}
