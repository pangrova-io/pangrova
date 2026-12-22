package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.SourceSnapshotReport;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/** Runs public SQL through exact committed REMOTE shuffle ranges. */
@E2ETest
@ResourceLock("pangrova-shuffle-acceptance-aws-properties")
class RemoteShuffleSqlCoalescingE2ETest extends ContainerTestBase {
    private static final Logger LOG = LoggerFactory.getLogger(RemoteShuffleSqlCoalescingE2ETest.class);

    @Test
    void groupedSqlCoalescesFourCommittedPartitionsAndDrainsTheQuery() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                runQuery(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Local process diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void lateralSeriesOverStoredRangesRetainsPerRowBoundsAcrossWorkers() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                String table = "spec_catalog.default.series_ranges";
                processes.command("CREATE TABLE " + table + " (grp BIGINT, lo BIGINT, hi BIGINT, inc BIGINT)",
                        ResultProtocol.GRPC_TLS);
                for (String row : List.of("(1,1,3,1)", "(2,4,2,1)", "(3,8,9,1)", "(4,12,9,-2)")) {
                    processes.command("INSERT INTO " + table + " VALUES " + row, ResultProtocol.GRPC_TLS);
                }
                processes.startSecondWorker();
                var result = processes.query("SELECT r.grp, SUM(s.n) AS total FROM " + table + " AS r "
                        + "CROSS JOIN LATERAL TABLE(GENERATE_SERIES(r.lo,r.hi,r.inc)) AS s(n) "
                        + "GROUP BY r.grp ORDER BY r.grp", ResultProtocol.GRPC_TLS);
                assertThat(resultRows(result.output())).containsExactly(
                        List.of("1", "6"), List.of("3", "17"), List.of("4", "22"));
                Awaitility.await("lateral series releases both producers").atMost(Duration.ofSeconds(30))
                        .untilAsserted(() -> {
                            assertThat(releasedWorkers(processes, result.queryId()))
                                    .contains("local-worker-1", "local-worker-2");
                            assertThat(processes.status(result.queryId()).drained()).isTrue();
                            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
                            assertThat(processes.activeTenantReservations()).isZero();
                        });
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                LOG.info("event=lateral_series_verified queryId={} result={}", result.queryId(), resultRows(result.output()));
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Lateral series diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void fullHashJoinCoalescesBothInputsWithoutLosingDuplicatesOrUnmatchedRows() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                verifyFullJoin(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Local process diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void threeInputJoinRetainsOuterRowsAndDuplicatesAcrossRemoteStages() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                verifyThreeInputs(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Three-input shuffle diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyThreeInputs(IndependentLocalProcesses processes) throws Exception {
        processes.startCoordinatorAndFirstWorker();
        processes.createSourceCatalog();
        String left = "spec_catalog.default.remote_three_left";
        String right = "spec_catalog.default.remote_three_right";
        String dimension = "spec_catalog.default.remote_three_dimension";
        seedJoinInput(processes, left, 100, 2);
        seedJoinInput(processes, right, 200, 3);
        seedJoinInput(processes, dimension, 300, 2);
        processes.startSecondWorker();

        var result = processes.query("""
                SELECT COALESCE(l.payload, 0) AS lp, COALESCE(r.payload, 0) AS rp, COALESCE(d.payload, 0) AS dp
                FROM %s l FULL OUTER JOIN %s r ON l.id = r.id
                LEFT JOIN %s d ON COALESCE(l.id, r.id) = d.id
                ORDER BY lp, rp, dp
                """.formatted(left, right, dimension), ResultProtocol.GRPC_TLS);
        assertThat(resultRows(result.output(), 3)).containsExactly(
                List.of("0", "203", "0"), List.of("0", "204", "0"),
                List.of("101", "201", "301"), List.of("101", "201", "302"),
                List.of("101", "202", "301"), List.of("101", "202", "302"),
                List.of("102", "201", "301"), List.of("102", "201", "302"),
                List.of("102", "202", "301"), List.of("102", "202", "302"),
                List.of("103", "0", "303"), List.of("104", "0", "0"));

        Awaitility.await("three-input Shuffle and all Native attempts released").atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> {
                    assertThat(processes.status(result.queryId()).drained()).isTrue();
                    assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
                    assertThat(processes.activeTenantReservations()).isZero();
                    assertThat(releasedWorkers(processes, result.queryId()))
                            .contains("local-worker-1", "local-worker-2");
                    var reports = successfulReleasedReports(processes, result.queryId());
                    var sources = reports.stream()
                            .flatMap(report -> report.getCoverage().getSourceSnapshotsList().stream())
                            .toList();
                    assertThat(sources).extracting(SourceSnapshotReport::getSourceId)
                            .contains(left, right, dimension);
                    assertThat(sources).allSatisfy(source -> {
                        assertThat(source.getSnapshotId()).isNotBlank();
                        assertThat(source.getCompletedWorkUnits()).isEqualTo(source.getExpectedWorkUnits());
                    });
                    assertThat(reports.stream()
                            .filter(report -> report.getNativeTaskStats().getShufflePayloadBytes() > 0)
                            .map(report -> report.getAttempt().getStageId()).distinct().count()).isGreaterThan(1);
                });
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private static List<TaskReport> successfulReleasedReports(IndependentLocalProcesses processes, String queryId)
            throws com.google.protobuf.InvalidProtocolBufferException {
        var reports = new java.util.ArrayList<TaskReport>();
        for (var delivery : processes.reports().deliveries()) {
            var report = delivery.report();
            var response = delivery.response().get();
            if (!queryId.equals(report.queryId()) || report.canonicalTaskReport() == null
                    || response == null || response.statusCode() != 200) continue;
            var canonical = TaskReport.parseFrom(report.canonicalTaskReport());
            if (canonical.getState() == TaskState.TASK_STATE_FINISHED
                    && canonical.getExecutionDrainState() == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED) {
                reports.add(canonical);
            }
        }
        return reports;
    }

    @ParameterizedTest
    @CsvSource({"iceberg,BIGINT", "iceberg,INTEGER",
            "paimon,BIGINT", "paimon,INTEGER", "paimon,SMALLINT", "paimon,TINYINT"})
    void selectiveBuildUsesHashExchangeWithRemoteShuffle(String connector, String keyType) throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                verifySelectiveBuild(processes, connector, keyType);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Local process diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifySelectiveBuild(IndependentLocalProcesses processes, String connector, String keyType)
            throws Exception {
        String catalog = "iceberg".equals(connector) ? "spec_catalog" : "filter_paimon";
        processes.allowCatalog(catalog);
        processes.startCoordinatorAndFirstWorker();
        var protocol = ResultProtocol.GRPC_TLS;
        processes.createSourceCatalog();
        if ("paimon".equals(connector)) {
            String warehouse = processes.warehouse().resolve(connector).toString().replace("'", "''");
            processes.command("CREATE CATALOG " + catalog + " USING " + connector
                    + " WITH ('warehouse'='" + warehouse + "')", protocol);
            processes.command("CREATE SCHEMA IF NOT EXISTS " + catalog + ".default", protocol);
        }
        String probe = catalog + ".default.remote_selective_probe";
        String build = "spec_catalog.default.remote_selective_build";
        processes.command("CREATE TABLE " + probe + " (id " + keyType + ", payload BIGINT) PARTITIONED BY (id)", protocol);
        processes.command("CREATE TABLE " + build + " (id " + keyType + ")", protocol);
        var rows = IntStream.range(-20, 20).mapToObj(id -> "(" + id + "," + (100 + id) + ")")
                .collect(Collectors.joining(","));
        processes.command("INSERT INTO " + probe + " VALUES " + rows, protocol);
        if ("paimon".equals(connector)) {
            // Paimon exposes snapshot record count and keeps physical size and unit count unknown at bind time.
            processes.command("INSERT INTO " + probe + " SELECT CAST(-20 AS " + keyType
                    + "), n FROM GENERATE_SERIES(1000, 1000999) AS filler(n)", protocol);
        }
        if ("paimon".equals(connector)) {
            // The remote hash path needs more than one independently scannable unit.
            for (String key : List.of("-19", "-19", "15", "NULL")) {
                processes.command("INSERT INTO " + build + " VALUES (" + key + ")", protocol);
            }
        } else {
            processes.command("INSERT INTO " + build + " VALUES (-19),(-19),(15),(NULL)", protocol);
        }
        processes.startSecondWorker();

        // Iceberg stores narrow declared integers as INTEGER. Bind the produced
        // key to the real Paimon width before using its summary as a scan filter.
        String buildInput = "paimon".equals(connector)
                ? "(SELECT CAST(id AS " + keyType + ") AS id FROM " + build + ")" : build;
        var result = processes.query("SELECT p.id, p.payload FROM " + probe + " p JOIN " + buildInput
                + " b ON p.id = b.id ORDER BY p.id", protocol);
        assertThat(resultRows(result.output())).containsExactly(List.of("-19", "81"), List.of("-19", "81"),
                List.of("15", "115"));
        Awaitility.await("remote selective join fully drains").atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(processes.status(result.queryId()).drained()).isTrue();
            assertThat(releasedWorkers(processes, result.queryId())).isNotEmpty();
            assertThat(processes.activeTenantReservations()).isZero();
            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
        });
        var ranges = processes.reports().deliveries().stream()
                .filter(delivery -> result.queryId().equals(delivery.report().queryId()))
                .map(delivery -> delivery.report().terminalEvidence())
                .filter(java.util.Objects::nonNull)
                .flatMap(evidence -> evidence.report().getNativeTaskStats().getBuildKeySummariesList().stream())
                .flatMap(summary -> summary.getRangesList().stream())
                .distinct().toList();
        assertThat(ranges).hasSize(2).allMatch(range -> range.getMinimum() == range.getMaximum());
        assertThat(ranges).extracting(range -> range.getMinimum()).containsExactlyInAnyOrder(-19L, 15L);
        LOG.info(
                "event=selective_remote_shuffle connector={} keyType={} rows={} exactRanges={}",
                connector, keyType, resultRows(result.output()).size(), ranges);
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private static void verifyFullJoin(IndependentLocalProcesses processes) throws Exception {
        processes.startCoordinatorAndFirstWorker();
        processes.createSourceCatalog();
        String left = "spec_catalog.default.coalesced_join_left";
        String right = "spec_catalog.default.coalesced_join_right";
        seedJoinInput(processes, left, 100, 2);
        seedJoinInput(processes, right, 200, 3);
        processes.startSecondWorker();

        var execution = observeJoinBeforeRetirement(processes,
                "SELECT COALESCE(l.payload, 0) AS lp, COALESCE(r.payload, 0) AS rp "
                        + "FROM " + left + " l FULL OUTER JOIN " + right + " r ON l.id = r.id ORDER BY lp, rp");
        var result = execution.result();
        assertThat(resultRows(result.output())).containsExactly(
                List.of("0", "203"), List.of("0", "204"), List.of("101", "201"), List.of("101", "202"),
                List.of("102", "201"), List.of("102", "202"), List.of("103", "0"), List.of("104", "0"));

        var decision = Pattern.compile("event=shuffle_input_coalesced queryId=" + Pattern.quote(result.queryId())
                + " stageId=(\\d+) sourcePartitions=4 consumers=1 inputs=2");
        Awaitility.await("one aligned join consumer and full drain").atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            var matcher = decision.matcher(processes.coordinatorLog());
            assertThat(matcher.find()).isTrue();
            int joinStage = Integer.parseInt(matcher.group(1));
            assertThat(releasedStagePartitions(processes, result.queryId(), joinStage)).containsExactly(0);
            assertOriginalJoinIssuance(processes, result.queryId(), joinStage, execution.admitted());
            assertThat(releasedWorkers(processes, result.queryId())).contains("local-worker-1", "local-worker-2");
            assertThat(processes.status(result.queryId()).drained()).isTrue();
            assertThat(processes.activeTenantReservations()).isZero();
            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
        });
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private record JoinExecution(IndependentLocalProcesses.QueryResult result,
            List<OriginalStageIssuanceBarrier.Issuance> admitted) { }

    // JdbcExecutionRetirement deletes the task journal on drain. Observe it while the final
    // output report is in flight, then compare those sealed attempts to the actual released reports.
    private static JoinExecution observeJoinBeforeRetirement(IndependentLocalProcesses processes, String sql)
            throws Exception {
        var previous = processes.reports().deliveries().stream()
                .map(delivery -> delivery.report().queryId()).collect(Collectors.toSet());
        var terminal = new CompletableFuture<String>();
        try (var held = processes.reports().holdReports(report -> {
            if (report.stageId() != 0 || !"FINISHED".equals(report.state())
                    || previous.contains(report.queryId())) return false;
            terminal.complete(report.queryId());
            return true;
        })) {
            var client = ManagedExecutorFactory.newSingleThreadExecutor("observe-join-issuance");
            try {
                var future = client.submit(() -> processes.query(sql, ResultProtocol.GRPC_TLS));
                Awaitility.await("final output report before query retirement").atMost(Duration.ofSeconds(90))
                        .until(() -> {
                            if (future.isDone()) future.get();
                            return terminal.isDone();
                        });
                var id = terminal.get();
                var admitted = OriginalStageIssuanceBarrier.committedTasks(processes.metadataDataSource(), id);
                held.close();
                var result = future.get(90, TimeUnit.SECONDS);
                assertThat(result.queryId()).isEqualTo(id);
                return new JoinExecution(result, admitted);
            } finally {
                held.close();
                client.shutdownNow();
                assertThat(client.awaitTermination(35, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    private static void assertOriginalJoinIssuance(IndependentLocalProcesses processes, String queryId,
            int joinStage, List<OriginalStageIssuanceBarrier.Issuance> admitted) throws Exception {
        var consumer = admitted.stream().filter(task -> task.stageId() == joinStage).toList();
        var released = successfulReleasedReports(processes, queryId);
        assertThat(consumer).singleElement().satisfies(task -> {
            assertThat(task.partitionId()).isZero();
            assertThat(released).anySatisfy(report -> {
                var attempt = report.getAttempt();
                assertThat(attempt.getTaskId()).isEqualTo(task.taskId());
                assertThat(attempt.getPartitionId()).isEqualTo(task.partitionId());
                assertThat(attempt.getExecutionOwner().getFencingToken()).isEqualTo(task.ownerFence());
                var identity = attempt.getWorkerExecutionIdentity();
                assertThat(identity.getAdmissionDomainId()).isEqualTo(task.workerAdmissionDomain());
                assertThat(identity.getIncarnationId()).isEqualTo(task.workerIncarnation());
            });
        });
        assertThat(admitted).extracting(OriginalStageIssuanceBarrier.Issuance::taskId).doesNotHaveDuplicates();
    }

    static void seedJoinInput(IndependentLocalProcesses processes, String table, int base, int unmatched)
            throws Exception {
        processes.command("CREATE TABLE " + table + " (id BIGINT, payload BIGINT)", ResultProtocol.GRPC_TLS);
        var keys = List.of("1", "1", Integer.toString(unmatched), "NULL");
        for (int row = 0; row < keys.size(); row++) {
            processes.command("INSERT INTO " + table + " VALUES (" + keys.get(row) + "," + (base + row + 1) + ")",
                    ResultProtocol.GRPC_TLS);
        }
    }

    static List<List<String>> resultRows(String output) {
        return resultRows(output, 2);
    }

    private static List<List<String>> resultRows(String output, int columns) {
        return output.lines().filter(line -> line.startsWith("|")).skip(1)
                .map(line -> Arrays.stream(line.split("\\|", -1)).skip(1).limit(columns).map(String::trim).toList())
                .toList();
    }

    private static Set<Integer> releasedStagePartitions(IndependentLocalProcesses processes, String queryId, int stageId)
            throws com.google.protobuf.InvalidProtocolBufferException {
        var partitions = new HashSet<Integer>();
        for (var delivery : processes.reports().deliveries()) {
            var report = delivery.report();
            var response = delivery.response().get();
            if (!queryId.equals(report.queryId()) || report.canonicalTaskReport() == null
                    || response == null || response.statusCode() != 200) continue;
            var canonical = TaskReport.parseFrom(report.canonicalTaskReport());
            if (canonical.getAttempt().getStageId() == stageId && canonical.getState() == TaskState.TASK_STATE_FINISHED
                    && canonical.getExecutionDrainState() == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED) {
                partitions.add(canonical.getAttempt().getPartitionId());
            }
        }
        return partitions;
    }

    private static void runQuery(IndependentLocalProcesses processes) throws Exception {
        processes.startCoordinatorAndFirstWorker();
        processes.createSourceCatalog();
        String table = "spec_catalog.default.remote_coalescing";
        processes.command("CREATE TABLE " + table + " (grp BIGINT, id BIGINT)", ResultProtocol.GRPC_TLS);
        for (int partition = 0; partition < 4; partition++) {
            int key = partition * 10;
            processes.command("INSERT INTO " + table + " VALUES (0," + key + "),(1," + (key + 1)
                    + "),(1," + (key + 2) + "),(2," + (key + 3) + "),(3," + (key + 4) + ")",
                    ResultProtocol.GRPC_TLS);
        }
        processes.startSecondWorker();
        var result = processes.query("SELECT grp, COUNT(*) AS n FROM " + table + " GROUP BY grp ORDER BY grp",
                ResultProtocol.GRPC_TLS);
        assertThat(resultRows(result.output())).containsExactly(List.of("0", "4"), List.of("1", "8"), List.of("2", "4"), List.of("3", "4"));

        Awaitility.await("committed ranges and real query drain").atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(processes.coordinatorLog().lines()
                    .filter(line -> line.contains("event=shuffle_input_coalesced queryId=" + result.queryId())))
                    .anySatisfy(line -> assertThat(line).contains("sourcePartitions=4 consumers=1"));
            assertThat(releasedWorkers(processes, result.queryId()))
                    .contains("local-worker-1", "local-worker-2");
            assertThat(processes.status(result.queryId()).drained()).isTrue();
            assertThat(processes.activeTenantReservations()).isZero();
            try (var connection = processes.metadataDataSource().getConnection();
                    var statement = connection.prepareStatement(
                            "SELECT 1 FROM shuffle.shuffle_allocation WHERE query_id = ?")) {
                statement.setString(1, result.queryId());
                try (var rows = statement.executeQuery()) {
                    assertThat(rows.next()).isFalse();
                }
            }
            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
        });
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private static Set<String> releasedWorkers(IndependentLocalProcesses processes, String queryId)
            throws com.google.protobuf.InvalidProtocolBufferException {
        Set<String> workers = new HashSet<>();
        for (var delivery : processes.reports().deliveries()) {
            var report = delivery.report();
            var response = delivery.response().get();
            if (!queryId.equals(report.queryId()) || report.canonicalTaskReport() == null
                    || response == null || response.statusCode() != 200) continue;
            var canonical = TaskReport.parseFrom(report.canonicalTaskReport());
            if (canonical.getState() == TaskState.TASK_STATE_FINISHED
                    && canonical.getExecutionDrainState() == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED) {
                workers.add(report.workerId());
            }
        }
        return workers;
    }
}
