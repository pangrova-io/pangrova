package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.enums.ResultDisposition;
import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Same production JVM launcher with transparent HTTP fault boundaries and real Native Flight. */
final class IndependentSpeculationProcesses implements AutoCloseable {
    private static final long MIN_DISPATCH_MEMORY_BYTES = 64L * 1024 * 1024;
    private final IndependentLocalProcesses local;
    private final ExecutorService clientCommands = ManagedExecutorFactory.newSingleThreadExecutor("process-sql-client");
    private final List<WorkerNetwork> networks = new ArrayList<>();
    private ProcessInputSnapshot input;

    IndependentSpeculationProcesses() throws Exception {
        local = new IndependentLocalProcesses(true);
        try {
            for (int number = 1; number <= 2; number++) {
                var target = new AtomicReference<URI>();
                var http = new ProcessWorkerHttpRelay(() -> Objects.requireNonNull(target.get(), "Worker registration"));
                networks.add(new WorkerNetwork("local-worker-" + number, http, target));
            }
            local.reports().mapWorkerHttpPorts(actual -> {
                var network = networks.stream().filter(worker -> worker.workerId().equals(actual.workerId()))
                        .findFirst().orElseThrow();
                network.target().set(URI.create("http://" + actual.httpHost() + ":" + actual.httpPort()));
                return network.http().port();
            });
        } catch (Exception | Error failure) {
            try { close(); } catch (Exception cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    void start() throws Exception {
        try {
            local.startCoordinatorAndFirstWorker();
            input = new ProcessInputSnapshot(local.warehouse(), local.hostJdbcUrl());
            local.createSourceCatalog();
            local.startSecondWorker();
            awaitSchedulableWorkers();
        } catch (Exception | Error failure) {
            failure.addSuppressed(new IllegalStateException("Independent speculation diagnostics retained at "
                    + local.retainDiagnostics()));
            throw failure;
        }
    }

    void allowCatalog(String catalog, String... schemas) { local.allowCatalog(catalog, schemas); }

    void provisionOriginalPaimonWriter(PaimonQualificationCatalog catalog, String create) throws IOException {
        local.provisionPaimonFirstRead(catalog, create);
        local.enableOrdinaryWriteReceipts();
    }

    void enrollOriginalPaimonWriter(String catalog, java.nio.file.Path reports) throws Exception {
        local.verifyProvisionedPaimon();
        local.enrollPaimonCompaction(catalog,
                IndependentPaimonCompactionE2ETest.unqualifiedCreate(local, reports, catalog));
    }

    ProcessPaimonCatalog originalPaimon(String catalog) throws Exception {
        return local.paimon(catalog);
    }

    void enableOriginalIcebergWriters() throws IOException { local.enableOrdinaryWriteReceipts(); }

    void enrollOriginalIcebergWriters(String catalog, URI endpoint, java.nio.file.Path reports) throws Exception {
        IndependentIcebergWriteE2ETest.declareCatalog(local, endpoint, catalog, "recovery-warehouse");
        local.command("CREATE SCHEMA IF NOT EXISTS " + catalog + ".default", ResultProtocol.GRPC_TLS);
        java.nio.file.Path evidence;
        try (var connection = local.openJdbc(); var sql = connection.createStatement()) {
            String probe = catalog + ".default.recovery_probe";
            sql.execute("CREATE TABLE " + probe + " (id BIGINT) WITH ('format-version'='2')");
            var refusal = org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                    () -> sql.execute("INSERT INTO " + probe + " VALUES (1)"));
            evidence = java.nio.file.Files.writeString(reports.resolve("iceberg-recovery-refusal.txt"), refusal.getMessage());
        }
        local.enrollIcebergWrites(catalog, evidence);
        awaitSchedulableWorkers();
    }

    ProcessMetaAuthority.IcebergCatalogPointer originalIcebergPointer(String catalog, String table) throws IOException {
        var authority = local.stageAuthority();
        return authority.meta().icebergCatalogPointer(authority.coordinator(), catalog, "default", table);
    }

    ProcessMetaAuthority.IcebergCatalogPointer rememberEmptyOriginalIceberg(String catalog, String table) throws Exception {
        var original = originalIcebergPointer(catalog, table);
        try (var connection = local.openJdbc(); var sql = connection.createStatement();
                var rows = sql.executeQuery("SELECT COUNT(*) FROM " + catalog + ".default." + table)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isZero();
            assertThat(rows.next()).isFalse();
        }
        assertThat(originalIcebergPointer(catalog, table)).isEqualTo(original);
        return original;
    }

    long originalIcebergRows(String catalog, String table, ProcessMetaAuthority.IcebergCatalogPointer empty)
            throws Exception {
        var current = originalIcebergPointer(catalog, table);
        if (!current.deployment().equals(empty.deployment()) || !current.table().equals(empty.table())
                || !current.root().equals(empty.root())) {
            throw new IllegalStateException("Managed recovery replaced the original table identity");
        }
        // This exact unchanged accepted CREATE pointer was independently checked with real SQL.
        if (current.equals(empty)) return 0L;
        if (current.headRevision() <= empty.headRevision() || current.metadataUri().equals(empty.metadataUri())) {
            throw new IllegalStateException("Managed recovery did not advance the original immutable metadata");
        }
        try (var opened = ProcessManagedIcebergOracle.open(local, catalog + ".default." + table);
                var tasks = opened.table().newScan().useSnapshot(opened.snapshot()).planFiles()) {
            long count = 0;
            for (var task : tasks) count = Math.addExact(count, task.file().recordCount());
            assertThat(opened.table().currentSnapshot().summary().get("total-records")).isEqualTo(Long.toString(count));
            assertThat(originalIcebergPointer(catalog, table)).isEqualTo(current);
            return count;
        }
    }

    void enableOriginalLanceWriters() throws IOException { local.enableOrdinaryWriteReceipts(); }
    void enrollOriginalLanceWriters() throws Exception { local.enrollOrdinaryWorkers(); }

    ProcessMetaAuthority.OriginalLanceHead originalLanceHead(String catalog, String schema, String table)
            throws IOException {
        return local.originalLanceHead(catalog, schema, table);
    }

    private void awaitSchedulableWorkers() {
        var client = HttpClient.newHttpClient();
        String credentials = ProcessSecurityAuthority.USER + ":" + ProcessSecurityAuthority.PASSWORD;
        var request = HttpRequest.newBuilder(coordinator().resolve("/api/workers"))
                .header("Authorization", "Basic " + Base64.getEncoder()
                        .encodeToString(credentials.getBytes(StandardCharsets.UTF_8)))
                .timeout(Duration.ofSeconds(5)).GET().build();
        await("both independent Workers have dispatch capacity").atMost(Duration.ofSeconds(30))
                .pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
                    var response = client.send(request, HttpResponse.BodyHandlers.ofString());
                    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
                    assertThat(twoWorkersSchedulable(JsonMapperFactory.shared().readTree(response.body())))
                            .as(response.body()).isTrue();
                });
    }

    static boolean twoWorkersSchedulable(JsonNode workers) {
        if (workers == null || !workers.isArray()) return false;
        boolean first = false;
        boolean second = false;
        for (JsonNode worker : workers) {
            boolean schedulable = "ACTIVE".equals(worker.path("healthState").asText())
                    && !"CRITICAL".equals(worker.path("memoryPressure").asText())
                    && worker.path("availableMemoryBytes").asLong() >= MIN_DISPATCH_MEMORY_BYTES;
            if (schedulable && "local-worker-1".equals(worker.path("workerId").asText())) first = true;
            if (schedulable && "local-worker-2".equals(worker.path("workerId").asText())) second = true;
        }
        return first && second;
    }

    ProcessStatusReportRelay reports() { return local.reports(); }
    ProcessInputSnapshot input() { return Objects.requireNonNull(input, "Processes have not started"); }
    java.nio.file.Path warehouse() { return local.warehouse(); }
    List<WorkerNetwork> workers() { return List.copyOf(networks); }
    URI coordinator() { return URI.create("http://127.0.0.1:" + local.coordinatorPort()); }
    long pid(String workerId) { return local.pid(workerId); }
    void crashWorker(String workerId) throws InterruptedException { local.crashWorker(workerId); }
    java.nio.file.Path retainDiagnostics() { return local.retainDiagnostics(); }
    int activeTenantReservations() { return local.activeTenantReservations(); }
    QueryStatusResponse queryStatus(String queryId) { return local.status(queryId); }
    HttpResponse<byte[]> replayReport(ProcessStatusReportRelay.Delivery actual) throws Exception {
        return local.replayReport(actual);
    }

    CompletableFuture<SqlOutput> execute(String sql, ResultDisposition expected) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                var result = local.executeSql(sql, ResultProtocol.GRPC_TLS);
                if (result.exitCode() == 0) {
                    local.requireSuccessfulExecution(result, expected, ResultProtocol.GRPC_TLS);
                }
                return new SqlOutput(result.exitCode(), Objects.requireNonNullElse(result.output(), ""),
                        result.exitCode() == 0 ? "" : result.errors());
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new java.util.concurrent.CompletionException(failure);
            } catch (Exception failure) {
                throw new java.util.concurrent.CompletionException(failure);
            }
        }, clientCommands);
    }

    List<IssuedTask> issuedTasks() throws IOException {
        var tasks = new ArrayList<IssuedTask>();
        for (WorkerNetwork worker : networks) {
            for (var transfer : worker.http().transfers()) {
                if (transfer.isTaskSubmission()) tasks.add(new IssuedTask(worker.workerId(), transfer.submittedTask(), transfer));
            }
        }
        return List.copyOf(tasks);
    }

    @Override public void close() throws Exception {
        local.reports().releaseReports();
        clientCommands.shutdown();
        if (!clientCommands.awaitTermination(40, TimeUnit.SECONDS)) {
            clientCommands.shutdownNow();
            if (!clientCommands.awaitTermination(40, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Independent CLI owner is still live: " + local.retainDiagnostics());
            }
        }
        Exception failure = null;
        try { local.close(); } catch (Exception cleanup) { failure = cleanup; }
        for (var network : networks) {
            try { network.http().close(); }
            catch (Exception cleanup) {
                if (failure == null) failure = cleanup;
                else failure.addSuppressed(cleanup);
            }
        }
        if (input != null) {
            try { input.close(); }
            catch (Exception cleanup) {
                if (failure == null) failure = cleanup;
                else failure.addSuppressed(cleanup);
            }
        }
        if (failure != null) throw failure;
    }

    record WorkerNetwork(String workerId, ProcessWorkerHttpRelay http, AtomicReference<URI> target) { }
    record IssuedTask(String workerId, SubmitTaskRequest request, ProcessWorkerHttpRelay.Transfer transfer) { }
    record SqlOutput(int exitCode, String output, String errors) {
        boolean succeeded() { return exitCode == 0 && !output.contains("Error") && !output.contains("Query failed"); }
    }
}
