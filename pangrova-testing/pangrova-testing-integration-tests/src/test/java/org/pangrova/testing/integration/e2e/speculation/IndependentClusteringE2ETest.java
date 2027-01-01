package org.pangrova.testing.integration.e2e.speculation;

import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.Test;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.protocol.rest.maintenance.ReclusterStageRequest;
import org.pangrova.protocol.rest.maintenance.ReclusterStageResult;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@E2ETest
class IndependentClusteringE2ETest extends ContainerTestBase {
    private static final String TABLE = "spec_catalog.default.clustered_orders";
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;

    @Test
    void recoversExactIcebergRewriteAfterTheJournalCannotRecordSuccess() throws Exception {
        try (var storage = new IndependentStageStorage(); var processes = new IndependentLocalProcesses(false)) {
            try {
                verifyRecovery(processes, storage);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Clustering diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void survivingWorkerRestagesWhenTheOriginalExitsBeforeItsReceiptArrives() throws Exception {
        var firstTarget = new AtomicReference<URI>();
        var secondTarget = new AtomicReference<URI>();
        try (var first = new ProcessWorkerHttpRelay(firstTarget::get);
                var second = new ProcessWorkerHttpRelay(secondTarget::get);
                var storage = new IndependentStageStorage();
                var processes = new IndependentLocalProcesses(false)) {
            processes.reports().mapWorkerHttpPorts(worker -> {
                boolean initial = worker.workerId().equals("local-worker-1");
                (initial ? firstTarget : secondTarget).set(
                        URI.create("http://" + worker.httpHost() + ":" + worker.httpPort()));
                return (initial ? first : second).port();
            });
            try {
                var gate = installReclusterGate(processes);
                prepareTable(processes, storage);
                await("the setup SQL releases its tenant slots").atMost(Duration.ofSeconds(45))
                        .until(() -> processes.activeTenantReservations() == 0);
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                assertUnauthenticatedStagingIsRejected(first);
                verifyStagingFailure(processes, first, second, gate);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Worker recluster diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void scopedSqlAcrossWorkerProcessesPreservesUnselectedRowsAndCoverage() throws Exception {
        try (var storage = new IndependentStageStorage(); var processes = new IndependentLocalProcesses(false)) {
            startManagedCatalog(processes, storage);
            processes.command("CREATE TABLE " + TABLE + " (id BIGINT, payload VARCHAR) PARTITIONED BY (payload)", FLIGHT);
            processes.command("INSERT INTO " + TABLE + " VALUES (3, 'blue'), (1, 'blue'), (2, 'red')", FLIGHT);
            processes.query("ALTER TABLE " + TABLE + " SET CLUSTERING ORDER (id, payload) MODE INTERLEAVE", FLIGHT);
            for (String group : java.util.List.of("blue", "red")) {
                assertThat(processes.query("RECLUSTER TABLE " + TABLE + " WHERE payload = '" + group + "'",
                        FLIGHT).output()).contains("RECLUSTER SUCCEEDED");
            }
            assertThat(processes.query("SHOW CLUSTERING STATUS FOR TABLE " + TABLE, FLIGHT).output())
                    .contains("100.00%");
            assertThat(processes.query("SELECT SUM(id) AS retained_total FROM " + TABLE, FLIGHT).output())
                    .containsPattern("(?m)^\\h*\\|\\h*6\\h*\\|\\h*$");
        }
    }

    @Test
    void scopedSqlRecoversAfterCoordinatorRestartAndPreservesOtherPartitions() throws Exception {
        try (var storage = new IndependentStageStorage(); var processes = new IndependentLocalProcesses(false)) {
            try {
                var gate = installReclusterGate(processes);
                prepareScopedTable(processes, storage);
                armRecluster(gate, true);
                var failed = processes.executeSql("RECLUSTER TABLE " + TABLE
                        + " WHERE payload = 'blue'", FLIGHT);
                assertThat(failed.exitCode()).isNotZero();
                var pending = originalRun(processes, gate);
                assertThat(pending.state()).isEqualTo("RUNNING");
                var published = replacementSnapshot(processes);
                assertThat(published).isNotEqualTo(pending.base());
                verifyScopedWinnerFiles(processes);

                releaseRecluster(gate);
                processes.restartQueryCoordinator();
                assertThat(processes.query("SHOW CLUSTERING STATUS FOR TABLE " + TABLE, FLIGHT).output())
                        .contains("CLUSTERED", "SUCCEEDED");
                var recovered = originalRun(processes, gate);
                assertThat(recovered.id()).isEqualTo(pending.id());
                assertThat(recovered.state()).isEqualTo("SUCCEEDED");
                assertThat(recovered.snapshot()).isEqualTo(published);
                assertThat(replacementSnapshot(processes)).isEqualTo(published);
                verifyScopedWinnerFiles(processes);
                assertThat(processes.query("SELECT payload, SUM(id) AS retained_total FROM " + TABLE
                        + " GROUP BY payload ORDER BY payload", FLIGHT).output())
                        .containsPattern("(?m)^\\h*\\|\\h*blue\\h*\\|\\h*4\\h*\\|\\h*$")
                        .containsPattern("(?m)^\\h*\\|\\h*red\\h*\\|\\h*2\\h*\\|\\h*$");
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Scoped clustering diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void assertUnauthenticatedStagingIsRejected(ProcessWorkerHttpRelay worker) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + worker.port()
                        + ReclusterStageRequest.PATH))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{}")).build();
        var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.discarding());
        assertThat(response.statusCode()).isEqualTo(401);
    }

    private static void verifyStagingFailure(IndependentLocalProcesses processes,
            ProcessWorkerHttpRelay first, ProcessWorkerHttpRelay second, java.nio.file.Path gate) throws Exception {
        armRecluster(gate, false);
        var dropped = new AtomicReference<InterruptedStage>();
        var workerExited = new CountDownLatch(1);
        first.disconnectAfterDelivery(transfer -> holdStagingReceipt("local-worker-1", transfer, dropped, workerExited));
        second.disconnectAfterDelivery(transfer -> holdStagingReceipt("local-worker-2", transfer, dropped, workerExited));
        var client = ManagedExecutorFactory.newSingleThreadExecutor("recluster-test-client");
        try {
            var query = client.submit(() -> processes.query("RECLUSTER TABLE " + TABLE, FLIGHT));
            await("the first Worker stages real files before publication").atMost(Duration.ofSeconds(40))
                    .until(() -> dropped.get() != null);
            var interrupted = dropped.get();
            var lost = receipt(interrupted.transfer());
            assertThat(lost.files()).isNotEmpty();
            var running = originalRun(processes, gate);
            assertThat(running.state()).isEqualTo("RUNNING");
            assertThat(publishedRewrites(processes)).isZero();
            processes.crashWorker(interrupted.workerId());
            workerExited.countDown();

            assertThat(query.get(3, TimeUnit.MINUTES).output()).contains("RECLUSTER SUCCEEDED", running.id());
            var survivor = interrupted.workerId().equals("local-worker-1") ? second : first;
            var winning = receipt(survivor.transfers().stream().filter(IndependentClusteringE2ETest::isStage)
                    .filter(transfer -> transfer.response().get().statusCode() == 200).findFirst().orElseThrow());
            assertThat(winning.attemptId()).isNotEqualTo(lost.attemptId());
            assertThat(winning.files()).isNotEmpty();
            assertThat(publishedRewrites(processes)).isEqualTo(1);
            assertThat(originalRun(processes, gate).id()).isEqualTo(running.id());
            verifyWinnerFiles(processes, lost, winning);
        } finally {
            workerExited.countDown();
            client.shutdownNow();
            assertThat(client.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static boolean holdStagingReceipt(String workerId, ProcessWorkerHttpRelay.Transfer transfer,
            AtomicReference<InterruptedStage> dropped, CountDownLatch workerExited) {
        if (!isStage(transfer) || transfer.response().get().statusCode() != 200
                || !dropped.compareAndSet(null, new InterruptedStage(workerId, transfer))) return false;
        try {
            if (!workerExited.await(35, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Worker did not exit before the staging receipt deadline");
            }
            return true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Staging receipt barrier was interrupted", interrupted);
        }
    }

    private static boolean isStage(ProcessWorkerHttpRelay.Transfer transfer) {
        return ReclusterStageRequest.PATH.equals(transfer.path().getPath());
    }

    private static ReclusterStageResult receipt(ProcessWorkerHttpRelay.Transfer transfer) throws java.io.IOException {
        return JsonMapperFactory.shared().readValue(transfer.response().get().body(), ReclusterStageResult.class);
    }

    private static long publishedRewrites(IndependentLocalProcesses processes) throws Exception {
        try (var original = ProcessManagedIcebergOracle.open(processes, TABLE)) {
            var table = original.table();
            return StreamSupport.stream(table.snapshots().spliterator(), false)
                    .filter(snapshot -> snapshot.operation().equals("replace")).count();
        }
    }

    private static void verifyWinnerFiles(IndependentLocalProcesses processes,
            ReclusterStageResult lost, ReclusterStageResult winning) throws Exception {
        try (var original = ProcessManagedIcebergOracle.open(processes, TABLE)) {
            var table = original.table();
            var snapshot = table.currentSnapshot();
            assertThat(snapshot.addedDataFiles(table.io())).isNotEmpty().allSatisfy(file -> {
                assertThat(file.path().toString()).contains(winning.attemptId().toString())
                        .doesNotContain(lost.attemptId().toString());
            });
            var ids = new ArrayList<Long>();
            for (var file : snapshot.addedDataFiles(table.io())) {
                try (CloseableIterable<Record> records =
                        Parquet.read(table.io().newInputFile(file.path().toString()))
                                .project(table.schema())
                                .createReaderFunc(schema -> GenericParquetReaders.buildReader(table.schema(), schema))
                                .build()) {
                    records.forEach(row -> ids.add((Long) row.getField("id")));
                }
            }
            assertThat(ids).containsExactlyInAnyOrder(1L, 2L, 3L);
        }
    }

    private static void prepareScopedTable(IndependentLocalProcesses processes, IndependentStageStorage storage) throws Exception {
        startManagedCatalog(processes, storage);
        processes.command("CREATE TABLE " + TABLE
                + " (id BIGINT, payload VARCHAR) PARTITIONED BY (payload)", FLIGHT);
        processes.command("INSERT INTO " + TABLE
                + " VALUES (3, 'blue'), (1, 'blue'), (2, 'red')", FLIGHT);
        processes.query("ALTER TABLE " + TABLE
                + " SET CLUSTERING ORDER (id, payload) MODE INTERLEAVE", FLIGHT);
    }

    private static void verifyScopedWinnerFiles(IndependentLocalProcesses processes) throws Exception {
        try (var original = ProcessManagedIcebergOracle.open(processes, TABLE)) {
            var table = original.table();
            var snapshot = table.currentSnapshot();
            assertThat(snapshot.addedDataFiles(table.io())).isNotEmpty().allSatisfy(file -> {
                assertThat(file.partition().get(0, String.class)).isEqualTo("blue");
                assertThat(file.path().toString()).contains("recluster-");
            });
            assertThat(snapshot.removedDataFiles(table.io())).isNotEmpty().allSatisfy(file ->
                    assertThat(file.partition().get(0, String.class)).isEqualTo("blue"));
            var ids = new ArrayList<Long>();
            for (var file : snapshot.addedDataFiles(table.io())) {
                try (CloseableIterable<Record> records =
                        Parquet.read(table.io().newInputFile(file.path().toString()))
                                .project(table.schema())
                                .createReaderFunc(schema -> GenericParquetReaders.buildReader(table.schema(), schema))
                                .build()) {
                    records.forEach(row -> ids.add((Long) row.getField("id")));
                }
            }
            assertThat(ids).containsExactlyInAnyOrder(1L, 3L);
        }
    }

    private static void prepareTable(IndependentLocalProcesses processes, IndependentStageStorage storage) throws Exception {
        startManagedCatalog(processes, storage);
        processes.command("CREATE TABLE " + TABLE + " (id BIGINT, payload VARCHAR)", FLIGHT);
        processes.command("INSERT INTO " + TABLE + " VALUES (3, 'third'), (1, 'first'), (2, 'second')", FLIGHT);
        processes.query("ALTER TABLE " + TABLE + " SET CLUSTERING ORDER (id) MODE LINEAR", FLIGHT);
        assertThat(processes.query("SHOW CLUSTERING STATUS FOR TABLE " + TABLE, FLIGHT).output())
                .contains("LINEAR", "PENDING");
    }

    private static void startManagedCatalog(IndependentLocalProcesses processes, IndependentStageStorage storage) throws Exception {
        processes.configureStageStorage(storage);
        processes.enableOrdinaryWriteReceipts();
        processes.startCoordinatorAndFirstWorker();
        ManagedDatasetCatalogFixture.declare(processes, storage, "spec_catalog", storage.sourceBucket(), "warehouse");
        processes.enrollManagedDatasetSource(storage, "spec_catalog");
    }

    private static void verifyRecovery(IndependentLocalProcesses processes, IndependentStageStorage storage) throws Exception {
        var gate = installReclusterGate(processes);
        prepareTable(processes, storage);
        armRecluster(gate, true);
        var failed = processes.executeSql("RECLUSTER TABLE " + TABLE, FLIGHT);
        assertThat(failed.exitCode()).isNotZero();
        var pending = originalRun(processes, gate);
        assertThat(pending.state()).isEqualTo("RUNNING");
        var published = replacementSnapshot(processes);
        assertThat(published).isNotEqualTo(pending.base());
        releaseRecluster(gate);

        processes.restartQueryCoordinator();
        assertThat(processes.query("SHOW CLUSTERING STATUS FOR TABLE " + TABLE, FLIGHT).output())
                .contains("CLUSTERED", "SUCCEEDED");
        var recovered = originalRun(processes, gate);
        assertThat(recovered.id()).isEqualTo(pending.id());
        assertThat(recovered.state()).isEqualTo("SUCCEEDED");
        assertThat(recovered.snapshot()).isEqualTo(published);
        assertThat(replacementSnapshot(processes)).isEqualTo(published);
        processes.query("ALTER TABLE " + TABLE + " SET CLUSTERING ORDER (id, payload) MODE INTERLEAVE", FLIGHT);
        assertThat(processes.query("SHOW CLUSTERING STATUS FOR TABLE " + TABLE, FLIGHT).output())
                .contains("INTERLEAVE", "PENDING");
        processes.query("RECLUSTER TABLE " + TABLE, FLIGHT);
        assertThat(processes.query("SHOW CLUSTERING STATUS FOR TABLE " + TABLE, FLIGHT).output())
                .contains("INTERLEAVE", "CLUSTERED", "SUCCEEDED");
        assertThat(processes.query("SELECT payload FROM " + TABLE + " ORDER BY id", FLIGHT).output())
                .contains("first", "second", "third", "3 rows");
    }

    private static java.nio.file.Path installReclusterGate(IndependentLocalProcesses processes)
            throws java.io.IOException {
        return processes.enableCoordinatorQualification(ReclusterTerminalFixtureMain.class,
                ReclusterTerminalFixtureMain.DIRECTORY_PROPERTY, "recluster-terminal", ReclusterTerminalGate.class,
                ProcessMutationFaults.class);
    }

    private static void armRecluster(java.nio.file.Path gate, boolean hold) throws java.io.IOException {
        java.nio.file.Files.writeString(gate.resolve("record-recluster"), "armed",
                java.nio.file.StandardOpenOption.CREATE_NEW);
        if (hold) java.nio.file.Files.writeString(gate.resolve("hold-recluster"), "armed",
                java.nio.file.StandardOpenOption.CREATE_NEW);
    }

    private static void releaseRecluster(java.nio.file.Path gate) throws java.io.IOException {
        String run = java.nio.file.Files.readString(gate.resolve("original-recluster"));
        assertThat(java.nio.file.Files.isRegularFile(gate.resolve("rejected-" + run))).isTrue();
        java.nio.file.Files.delete(gate.resolve("hold-recluster"));
        java.nio.file.Files.delete(gate.resolve("record-recluster"));
    }

    private static Run originalRun(IndependentLocalProcesses processes, java.nio.file.Path gate) throws java.io.IOException {
        var id = java.util.UUID.fromString(java.nio.file.Files.readString(gate.resolve("original-recluster")));
        var original = processes.originalRecluster(id);
        return new Run(original.runId().toString(), original.state().name(),
                original.versionBefore(), original.versionAfter());
    }

    private static String replacementSnapshot(IndependentLocalProcesses processes) throws SQLException {
        try (var connection = processes.openJdbc();
                var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT snapshot_id FROM " + TABLE
                        + "$snapshots WHERE operation = 'replace'")) {
            assertThat(rows.next()).isTrue();
            String snapshot = rows.getString(1);
            assertThat(rows.next()).isFalse();
            return snapshot;
        }
    }

    private record InterruptedStage(String workerId, ProcessWorkerHttpRelay.Transfer transfer) {}

    private record Run(String id, String state, String base, String snapshot) {}
}
