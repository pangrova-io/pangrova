package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.concurrency.ExecutorDrain;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@E2ETest
class IndependentRelationalWriteRecoveryE2ETest extends ContainerTestBase {

    @Test
    void wideInsertSelectFitsTheJvmArrowDecodeBudgetAndPublishesAllRows(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path reports) throws Exception {
        try (var objects = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
                var processes = IndependentLocalProcesses.indexed(org.pangrova.worker.function.NativeFunctionConfig.DEFAULT)) {
            try {
                String table = "lake.db.wide_stream_write";
                String create = "CREATE TABLE " + table + " (id BIGINT, payload VARCHAR)";
                configureManagedRecoveryTarget(processes, Target.ICEBERG,
                        IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(objects), reports, create);
                var protocol = ResultProtocol.GRPC_TLS;
                processes.command(create, protocol);
                String payload = "x".repeat(9216);
                var write = processes.command("INSERT INTO " + table + " SELECT n, '" + payload
                        + "' FROM GENERATE_SERIES(1, 2048) AS s(n)", protocol);
                assertThat(processes.stageAuthority().originalWriteReceipt(write.queryId()))
                        .hasValueSatisfying(receipt -> {
                            assertThat(receipt.state()).isEqualTo(WriteCommitState.COMMITTED);
                            assertThat(receipt.fingerprint()).isNotBlank();
                        });
                String sql = "SELECT id FROM " + table + " WHERE payload = '" + payload + "' ORDER BY id";
                try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
                    var read = client.beginQuery(sql, Map.of());
                    long deadline = System.currentTimeMillis() + Duration.ofSeconds(60).toMillis();
                    ProcessQueryResults.consumeAndDrain(client, read, ProcessQueryResults.awaitResult(read, deadline),
                            java.util.stream.LongStream.rangeClosed(1, 2048).boxed().toList(), deadline);
                }
                assertThat(processes.status(write.queryId()).drained()).isTrue();
                assertThat(processes.activeTenantReservations()).isZero();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Wide write diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Target.class)
    void survivingAttemptPublishesAfterOriginalWorkerExits(Target target,
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path reports) throws Exception {
        try (var objects = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
                var processes = new IndependentSpeculationProcesses()) {
            try {
                var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(objects);
                processes.allowCatalog(target.catalog(), "default", "db");
                if (target == Target.ICEBERG) processes.enableOriginalIcebergWriters();
                if (target == Target.LANCE) processes.enableOriginalLanceWriters();
                if (target == Target.PAIMON) processes.provisionOriginalPaimonWriter(
                        PaimonQualificationCatalog.minio(target.catalog(), "warehouse", endpoint),
                        "CREATE TABLE " + target.catalog() + ".default.recovered_output (id BIGINT, payload VARCHAR)");
                processes.start();
                if (target == Target.ICEBERG) processes.enrollOriginalIcebergWriters(target.catalog(), endpoint, reports);
                if (target == Target.LANCE) processes.enrollOriginalLanceWriters();
                if (target == Target.PAIMON) processes.enrollOriginalPaimonWriter(target.catalog(), reports);
                verifyWriteRecovery(processes, target, endpoint);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Write recovery process diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Target.class)
    void restartedCoordinatorResolvesTheExactWriteIntent(Target target,
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path reports) throws Exception {
        try (var objects = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
                var processes = IndependentLocalProcesses.indexed(org.pangrova.worker.function.NativeFunctionConfig.DEFAULT)) {
            try {
                var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(objects);
                verifyPublishedWriteRecovery(processes, target, endpoint, reports);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Catalog publication diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Target.class)
    void concurrentWritesPublishOnlyTheirFencedReceipts(Target target,
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path reports) throws Exception {
        try (var objects = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
                var processes = IndependentLocalProcesses.indexed(org.pangrova.worker.function.NativeFunctionConfig.DEFAULT)) {
            try {
                verifyConcurrentWrites(processes, target,
                        IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(objects), reports);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Concurrent write diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyConcurrentWrites(IndependentLocalProcesses processes, Target target,
            java.net.URI endpoint, java.nio.file.Path reports) throws Exception {
        String first = "lake.db.concurrent_first";
        String second = "lake.db.concurrent_second";
        var declarations = List.of("CREATE TABLE " + first + " (id BIGINT)",
                "CREATE TABLE " + second + " (id BIGINT)");
        configureManagedRecoveryTarget(processes, target, endpoint, reports, declarations);
        for (String create : declarations) processes.command(create, ResultProtocol.GRPC_TLS);
        // The signed managed enrollment already installed both actual Worker identities.

        var shared = runWritePair(processes, new Write(first, 11), new Write(first, 12));
        assertThat(shared).isNotEmpty();
        verifyCommittedRows(processes, first, shared);
        var separate = runWritePair(processes, new Write(first, 21), new Write(second, 22));
        assertThat(separate).containsExactly(21L, 22L);
        var expected = new ArrayList<>(shared);
        expected.add(21L);
        verifyCommittedRows(processes, first, expected);
        verifyCommittedRows(processes, second, List.of(22L));
        assertThat(processes.activeTenantReservations()).isZero();
        org.slf4j.LoggerFactory.getLogger(IndependentRelationalWriteRecoveryE2ETest.class).info(
                "event=concurrent_fenced_write_receipts connector={} shared={} separate={}", target, shared, separate);
    }

    private static List<Long> runWritePair(IndependentLocalProcesses processes, Write first, Write second)
            throws Exception {
        var starts = new CountDownLatch(1);
        var clients = ManagedExecutorFactory.newBoundedThreadPool("parallel-native-writes", 2, 2);
        try {
            var results = List.of(first, second).stream().map(write -> clients.submit(() -> {
                assertThat(starts.await(30, TimeUnit.SECONDS)).isTrue();
                return writeAndDrain(processes, write);
            })).toList();
            starts.countDown();
            var published = new ArrayList<Long>();
            for (var result : results) {
                var row = result.get(90, TimeUnit.SECONDS);
                if (row != null) published.add(row);
            }
            assertThat(processes.activeTenantReservations()).isZero();
            return published;
        } finally {
            ExecutorDrain.shutdownAndAwait(clients, 30_000);
        }
    }

    private static Long writeAndDrain(IndependentLocalProcesses processes, Write write) throws java.io.IOException {
        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var query = client.beginQuery("INSERT INTO " + write.table() + " VALUES (" + write.id() + ")", Map.of());
            long deadline = System.currentTimeMillis() + Duration.ofSeconds(75).toMillis();
            var status = query.awaitStatus(QueryWaitTarget.DRAINED, deadline);
            while (!Boolean.TRUE.equals(status.drained())) {
                status = query.awaitStatus(QueryWaitTarget.DRAINED, deadline);
            }
            var progress = processes.originalWriteProgress(status.queryId());
            if ("FINISHED".equals(status.state())) {
                assertThat(progress.phase()).isEqualTo(
                        org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.SOURCE_COMMITTED);
                var receipt = processes.stageAuthority().originalWriteReceipt(status.queryId());
                assertThat(status.resultDisposition()).isEqualTo(ResultDisposition.NONE);
                assertThat(receipt).hasValueSatisfying(value -> {
                    assertThat(value.state()).isEqualTo(WriteCommitState.COMMITTED);
                    assertThat(value.fingerprint()).isEqualTo(progress.fingerprint());
                });
                return write.id();
            }
            assertThat(status.state()).isEqualTo("FAILED");
            assertThat(status.error()).isNotNull();
            // In managed V17, the original source pointer and journal receipt share one atomic
            // commit. A failed competing writer must not have that confirmed source commit.
            assertThat(progress.phase()).isNotEqualTo(
                    org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.SOURCE_COMMITTED);
            assertThat(progress.retired()).contains(true);
            return null;
        }
    }

    private static void verifyCommittedRows(IndependentLocalProcesses processes, String table, List<Long> expected) {
        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var read = client.beginQuery("SELECT id FROM " + table + " ORDER BY id", Map.of());
            long deadline = System.currentTimeMillis() + Duration.ofSeconds(60).toMillis();
            ProcessQueryResults.consumeAndDrain(client, read, ProcessQueryResults.awaitResult(read, deadline),
                    expected, deadline);
        }
    }

    private record Write(String table, long id) {}

    private static void verifyPublishedWriteRecovery(IndependentLocalProcesses processes, Target target,
            java.net.URI endpoint, java.nio.file.Path reports) throws Exception {
        var gate = processes.enableCoordinatorQualification(OriginalWriteTerminalFixtureMain.class,
                OriginalWriteTerminalFixtureMain.DIRECTORY_PROPERTY, "original-write-terminal",
                OriginalWriteTerminalHold.class, ProcessMutationFaults.class);
        String table = "lake.db.recovery_after_publication";
        String create = "CREATE TABLE " + table + " (id BIGINT, payload VARCHAR)";
        configureManagedRecoveryTarget(processes, target, endpoint, reports, create);
        processes.command(create, ResultProtocol.GRPC_TLS);

        java.nio.file.Files.writeString(gate.resolve("hold-write-terminal"), "armed",
                java.nio.file.StandardOpenOption.CREATE_NEW);
        var client = java.util.concurrent.Executors.newSingleThreadExecutor();
        try {
            var write = client.submit(() -> processes.executeSql(
                    "INSERT INTO " + table + " VALUES (42, 'exact-publication')",
                    ResultProtocol.GRPC_TLS, Duration.ofSeconds(60)));
            var halted = gate.resolve("held-terminal");
            await("the original write's terminal request is held before delivery")
                    .atMost(Duration.ofSeconds(45)).until(() -> java.nio.file.Files.isRegularFile(halted));
            String original = java.nio.file.Files.readString(gate.resolve("original-write-id"));
            assertThat(java.nio.file.Files.readAllLines(halted)).hasSize(2).contains(original);
            var published = processes.originalWriteProgress(original);
            assertThat(published.phase()).isEqualTo(
                    org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.SOURCE_COMMITTED);
            assertThat(published.fingerprint()).isNotBlank();
            assertThat(processes.reports().deliveries().stream()
                    .map(ProcessStatusReportRelay.Delivery::report)
                    .filter(report -> original.equals(report.queryId()) && "FINISHED".equals(report.state())))
                    .anySatisfy(report -> {
                        assertThat(report.canonicalTaskReport()).isNotNull();
                        assertThat(report.writeResult()).isNotNull();
                        assertThat(report.writeResult().commitMetadata()).isNotEmpty();
                    });
            // V17 has no split catalog-pointer/PG-journal commit: the source CAS and original
            // write receipt have already committed together; only query terminal delivery is held.
            requireRows(processes, table, true);

            processes.restartStageCoordinatorKeepingWorkers(
                    () -> java.nio.file.Files.deleteIfExists(gate.resolve("hold-write-terminal")));
            try {
                assertThat(write.get(30, TimeUnit.SECONDS).exitCode()).isNotZero();
            } catch (java.util.concurrent.ExecutionException disconnected) {
                // The original client can lose its transport when the original process dies.
                assertThat(disconnected.getCause()).isNotNull();
            }
            await("the successor resolves the exact accepted write")
                    .atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
                        var recovered = processes.originalWriteProgress(original);
                        assertThat(recovered.phase()).isEqualTo(
                                org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.SOURCE_COMMITTED);
                        assertThat(recovered.fingerprint()).isEqualTo(published.fingerprint());
                        assertThat(recovered.terminalState()).isEqualTo("FINISHED");
                        assertThat(recovered.retired()).contains(true);
                        assertThat(processes.stageAuthority().originalWriteReceipt(original))
                                .hasValueSatisfying(receipt -> assertThat(receipt.fingerprint())
                                        .isEqualTo(published.fingerprint()));
                    });
            requireRows(processes, table, true);
        } finally {
            java.nio.file.Files.deleteIfExists(gate.resolve("hold-write-terminal"));
            client.shutdownNow();
        }
    }

    private static void configureManagedRecoveryTarget(IndependentLocalProcesses processes, Target target,
            java.net.URI endpoint, java.nio.file.Path reports, String create) throws Exception {
        configureManagedRecoveryTarget(processes, target, endpoint, reports, List.of(create));
    }

    private static void configureManagedRecoveryTarget(IndependentLocalProcesses processes, Target target,
            java.net.URI endpoint, java.nio.file.Path reports, List<String> declarations) throws Exception {
        processes.allowCatalog("lake", "db");
        if (target == Target.PAIMON) {
            processes.provisionPaimonFirstReads(PaimonQualificationCatalog.minio("lake", "warehouse", endpoint), declarations);
        }
        processes.enableOrdinaryWriteReceipts();
        processes.startCoordinatorAndFirstWorker();
        switch (target) {
            case ICEBERG -> {
                IndependentIcebergWriteE2ETest.declareCatalog(processes, endpoint, "lake", "warehouse");
                processes.command("CREATE SCHEMA IF NOT EXISTS lake.db", ResultProtocol.GRPC_TLS);
                java.nio.file.Path evidence;
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("CREATE TABLE lake.db.recovery_probe (id BIGINT) WITH ('format-version'='2')");
                    var refusal = org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                            () -> sql.execute("INSERT INTO lake.db.recovery_probe VALUES (1)"));
                    evidence = java.nio.file.Files.writeString(reports.resolve("iceberg-refusal.txt"), refusal.getMessage());
                }
                processes.enrollIcebergWrites("lake", evidence);
            }
            case PAIMON -> {
                processes.verifyProvisionedPaimon();
                processes.enrollPaimonCompaction("lake",
                        IndependentPaimonCompactionE2ETest.unqualifiedCreate(processes, reports, "lake"));
            }
            case LANCE -> {
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                processes.command("CREATE CATALOG lake WITH ('connector'='lance',"
                        + "'warehouse'='s3://fixture-bucket/warehouse',"
                        + "'native.storage.s3.endpoint'='" + endpoint + "','native.storage.s3.region'='us-east-1',"
                        + "'native.storage.s3.path-style-access'='true','native.storage.s3.tls-enabled'='false',"
                        + "'native.storage.s3.access-key'='minioadmin','native.storage.s3.secret-key'='minioadmin')",
                        ResultProtocol.GRPC_TLS);
                processes.command("CREATE SCHEMA IF NOT EXISTS lake.db", ResultProtocol.GRPC_TLS);
            }
        }
    }

    private static void requireRows(IndependentLocalProcesses processes, String table, boolean published)
            throws Exception {
        try (var connection = processes.openJdbc();
                var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT id, payload FROM " + table)) {
            assertThat(rows.next()).isEqualTo(published);
            if (!published) return;
            assertThat(rows.getLong(1)).isEqualTo(42L);
            assertThat(rows.getString(2)).isEqualTo("exact-publication");
            assertThat(rows.next()).isFalse();
        }
    }

    private static void verifyWriteRecovery(IndependentSpeculationProcesses processes, Target target,
            java.net.URI endpoint) throws Exception {
        String table = "recovered_output";
        String catalog = target.catalog();
        if (target != Target.ICEBERG) {
            if (target == Target.LANCE) {
                execute(processes, "CREATE CATALOG " + catalog + " WITH ('connector'='lance',"
                        + "'warehouse'='s3://fixture-bucket/warehouse',"
                        + "'native.storage.s3.endpoint'='" + endpoint + "','native.storage.s3.region'='us-east-1',"
                        + "'native.storage.s3.path-style-access'='true','native.storage.s3.tls-enabled'='false',"
                        + "'native.storage.s3.access-key'='minioadmin','native.storage.s3.secret-key'='minioadmin')");
                execute(processes, "CREATE SCHEMA IF NOT EXISTS " + catalog + ".default");
            }
            // Paimon was provisioned and enrolled before the actual original query.
        }
        String destination = catalog + ".default." + table;
        execute(processes, "CREATE TABLE " + destination + " (id BIGINT, payload VARCHAR)");
        var emptyIceberg = target == Target.ICEBERG
                ? processes.rememberEmptyOriginalIceberg(catalog, table) : null;

        String sql = "INSERT INTO " + destination + " SELECT id, payload FROM spec_catalog.default.input";
        try (var scenario = new SpeculativeProcessScenario(
                processes, SpeculativeProcessScenario.Fault.NONE, true, sql, ResultDisposition.NONE)) {
            var original = scenario.original();
            var originalAttempt = original.request().taskRequest().getAttempt();
            var originalReport = scenario.report(originalAttempt.getTaskId(), "FINISHED");
            assertThat(originalReport.report().writeResult().commitMetadata()).isNotEmpty();
            processes.crashWorker(original.workerId());

            var copy = scenario.copy();
            var copyAttempt = copy.request().taskRequest().getAttempt();
            var copyReport = scenario.report(copyAttempt.getTaskId(), "FINISHED");
            assertThat(copyReport.report().writeResult().commitMetadata()).isNotEmpty();
            assertThat(publishedRows(processes, target, table, emptyIceberg)).isZero();
            scenario.releaseCopy();
            await("surviving Worker publishes before original receipt is delivered").atMost(Duration.ofMinutes(2))
                    .untilAsserted(() -> assertThat(publishedRows(processes, target, table, emptyIceberg))
                            .isEqualTo(ProcessInputSnapshot.ROW_COUNT));
            assertThat(originalReport.response().get()).isNull();
            if (target == Target.LANCE) {
                assertThat(preparedOnWinner(processes, copy.workerId(), copyAttempt.getQueryOrJobId())).isTrue();
            }
            scenario.complete(true);
            assertThat(publishedRows(processes, target, table, emptyIceberg)).isEqualTo(ProcessInputSnapshot.ROW_COUNT);
        }
    }

    private static boolean preparedOnWinner(IndependentSpeculationProcesses processes, String winnerId,
            String queryId) throws java.io.IOException {
        var winner = processes.workers().stream().filter(worker -> worker.workerId().equals(winnerId))
                .findFirst().orElseThrow();
        for (var transfer : winner.http().transfers()) {
            if (!transfer.path().getPath().equals("/v1/native-dataset/control")) continue;
            var command = RuntimeCommand.parseFrom(transfer.body());
            if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_DISTRIBUTED_WRITE
                    && command.getPayload().unpack(PrepareDistributedWriteRequest.class).getExecutionId().equals(queryId)
                    && transfer.response().get() != null && transfer.response().get().statusCode() == 200) {
                return true;
            }
        }
        return false;
    }

    private static void execute(IndependentSpeculationProcesses processes, String sql) throws Exception {
        var result = processes.execute(sql, ResultDisposition.NONE).get(2, TimeUnit.MINUTES);
        assertThat(result.succeeded()).as(result.output() + result.errors()).isTrue();
    }

    private static long publishedRows(IndependentSpeculationProcesses processes, Target target, String table,
            ProcessMetaAuthority.IcebergCatalogPointer emptyIceberg) throws Exception {
        return switch (target) {
            case ICEBERG -> processes.originalIcebergRows(target.catalog(), table,
                    java.util.Objects.requireNonNull(emptyIceberg));
            case PAIMON -> paimonRows(processes, table);
            case LANCE -> lanceRows(processes, table);
        };
    }

    private static long paimonRows(IndependentSpeculationProcesses processes, String name) throws Exception {
        var catalog = processes.originalPaimon(Target.PAIMON.catalog());
        var key = new org.pangrova.connector.api.metadata.SourceTableKey(ProcessSecurityAuthority.TENANT,
                new org.pangrova.connector.api.metadata.table.SchemaTableName("default", name));
        var selected = catalog.select(key, java.util.OptionalLong.empty());
        if (selected.isEmpty()) return 0;
        var published = selected.orElseThrow().publication();
        assertThat(published.snapshot()).isEqualTo(1L);
        var sdk = catalog.snapshot(published);
        assertThat(sdk.id()).isEqualTo(published.snapshot());
        assertThat(catalog.rows(published)).hasSize(Math.toIntExact(sdk.totalRecordCount()));
        return sdk.totalRecordCount();
    }

    private static long lanceRows(IndependentSpeculationProcesses processes, String table)
            throws java.io.IOException {
        var head = processes.originalLanceHead(Target.LANCE.catalog(), "default", table);
        assertThat(head.version()).isEqualTo(head.rows() == 0 ? 0 : 1);
        return head.rows();
    }

    enum Target {
        ICEBERG, PAIMON, LANCE;

        String connector() { return name().toLowerCase(java.util.Locale.ROOT); }

        String catalog() { return "recovery_" + connector(); }

    }
}
