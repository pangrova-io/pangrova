package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.common.client.enums.CancelOutcome;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Public SQL/result transport against one Coordinator JVM and two independent Native Worker JVMs. */
@E2ETest
class IndependentLocalProcessesE2ETest extends ContainerTestBase {
    private static IndependentLocalProcesses processes;
    private static String orders;
    private static String customers;
    private static String regions;

    @BeforeAll
    static void start() throws Exception {
        processes = new IndependentLocalProcesses();
        try {
            processes.startCoordinatorAndFirstWorker();
            String suffix = UUID.randomUUID().toString().replace("-", "");
            orders = "spec_catalog.default.local_orders_" + suffix;
            customers = "spec_catalog.default.local_customers_" + suffix;
            regions = "spec_catalog.default.local_regions_" + suffix;
            processes.createSourceCatalog();
            seedTables();
            processes.startSecondWorker();
        } catch (Exception | Error failure) {
            failure.addSuppressed(new IllegalStateException(
                    "Local process diagnostics retained at " + processes.retainDiagnostics()));
            throw failure;
        }
    }

    @AfterAll
    static void stop() throws Exception {
        if (processes != null) processes.close();
    }

    @Test
    void clientsDiscoverThePackagedCoordinatorBuildAndApiRange() throws Exception {
        var version = processes.coordinatorBuildVersion();
        assertThat(version).isNotBlank();
        try (var http = processes.coordinatorClientBuilder().build(); var jdbc = processes.openJdbc()) {
            var info = http.serverInfo();
            assertThat(info.serverName()).isEqualTo("Pangrova");
            assertThat(info.serverVersion()).isEqualTo(version);
            assertThat(info.apiVersion()).isEqualTo(2);
            assertThat(info.minApiVersion()).isEqualTo(2);
            assertThat(jdbc.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class).serverInfo()).isEqualTo(info);
            assertThat(jdbc.getMetaData().getDatabaseProductVersion()).isEqualTo(version);
            assertThat(processes.cliServerInfo()).isEqualTo(
                    org.pangrova.common.json.JsonMapperFactory.shared().valueToTree(info));
        }
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python != null) processes.verifyInstalledServerInfo(java.nio.file.Path.of(python), version);
    }

    @Test
    void bindsPositionalValuesAcrossClientsAndReadsTheSeededScore() throws Exception {
        String sql = "SELECT score-? AS adjusted FROM " + orders + " WHERE id=? AND ? = 'a''?--' /* ? */";
        var parameters = List.of(-3, 42, "a'?--");
        long deadline = System.currentTimeMillis() + Duration.ofMinutes(1).toMillis();
        String queryId;
        try (var http = processes.coordinatorClientBuilder().build();
                var jdbc = processes.openJdbc();
                var statement = jdbc.prepareStatement(sql)) {
            var read = http.beginQuery(sql, parameters, Map.of());
            queryId = read.submission().queryId();
            try (var cursor = http.openResult(ProcessQueryResults.awaitResult(read, deadline), deadline)) {
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.value(0)).isEqualTo(45L);
                assertThat(cursor.next()).isFalse();
            }
            assertThat(awaitPhysicalDrain(read, deadline).state()).isEqualTo("FINISHED");
            assertThat(statement.getParameterMetaData().getParameterCount()).isEqualTo(3);
            statement.setInt(1, -3);
            statement.setInt(2, 42);
            statement.setString(3, "a'?--");
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(45L);
                assertThat(rows.next()).isFalse();
            }
            var submitted = statement.unwrap(org.pangrova.client.jdbc.PangrovaPreparedStatement.class)
                    .lastAcceptedSubmission().orElseThrow();
            ClientTaskProfiles.verify(processes, http, jdbc, submitted.queryId());
            var bound = statement.unwrap(org.pangrova.client.jdbc.PangrovaPreparedStatement.class);
            var draft = new java.io.ByteArrayOutputStream();
            bound.setQueryTimeout(60);
            assertThat(bound.exportArrowIpc(java.nio.channels.Channels.newChannel(draft))).isOne();
            var exported = bound.lastAcceptedSubmission().orElseThrow();
            assertThat(exported.queryId()).isNotEqualTo(submitted.queryId());
            assertThat(processes.status(exported.queryId()).drained()).isTrue();
            byte[] bytes = draft.toByteArray();
            try (var allocator = new org.apache.arrow.memory.RootAllocator(8 << 20);
                 var reader = new org.apache.arrow.vector.ipc.ArrowStreamReader(
                         new java.io.ByteArrayInputStream(bytes), allocator)) {
                var values = new ArrayList<Object>();
                while (reader.loadNextBatch()) {
                    var root = reader.getVectorSchemaRoot();
                    assertThat(root.getFieldVectors()).hasSize(1);
                    for (int i = 0; i < root.getRowCount(); i++) values.add(root.getVector(0).getObject(i));
                }
                assertThat(values).containsExactly(45L);
            }
            org.slf4j.LoggerFactory.getLogger(getClass()).info("JDBC IPC query={} sha256={}",
                    exported.queryId(), org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes));
        }
        var cli = processes.requireSuccessfulExecution(
                processes.executeSql(sql, ResultProtocol.GRPC_TLS, Duration.ofMinutes(1), Map.of(), parameters),
                ResultDisposition.STREAM, ResultProtocol.GRPC_TLS);
        assertThat(outputRows(cli.output())).containsExactly(List.of("45"));
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python != null) processes.verifyInstalledSqlBinding(java.nio.file.Path.of(python), sql);
        org.slf4j.LoggerFactory.getLogger(IndependentLocalProcessesE2ETest.class)
                .info("Bound score HTTP={} CLI={} table={} expected=45", queryId, cli.queryId(), orders);
    }

    @Test
    void twoWorkerShuffleAndGracefulWorkerRestartUseRealProcesses() throws Exception {
        try {
            exerciseTwoWorkerAndRestart();
        } catch (Exception | Error failure) {
            failure.addSuppressed(new IllegalStateException(
                    "Local process diagnostics retained at " + processes.retainDiagnostics()));
            throw failure;
        }
    }

    @Test
    void distinguishesEmptyFlightFromAResultlessCommitAtPhysicalDrain() throws Exception {
        long deadline = System.currentTimeMillis() + Duration.ofSeconds(60).toMillis();
        try (var client = processes.coordinatorClientBuilder().build()) {
            var read = client.beginQuery("SELECT id FROM " + orders + " WHERE id * id < 0", Map.of());
            assertThat(read.submission().resultDisposition()).isEqualTo(ResultDisposition.PENDING);
            var endpoint = ProcessQueryResults.awaitResult(read, deadline);
            try (var cursor = client.openResult(endpoint, deadline)) {
                assertThat(cursor.columns()).hasSize(1);
                assertThat(cursor.next()).isFalse();
            }
            var noRows = awaitPhysicalDrain(read, deadline);
            assertThat(noRows.state()).isEqualTo("FINISHED");
            assertThat(noRows.resultDisposition()).isEqualTo(ResultDisposition.STREAM);

            String writeTarget = "spec_catalog.default.resultless_" + UUID.randomUUID().toString().replace("-", "");
            processes.command("CREATE TABLE " + writeTarget + " (id BIGINT)", ResultProtocol.GRPC_TLS);
            var write = client.beginQuery("INSERT INTO " + writeTarget + " VALUES (37)", Map.of());
            assertThat(write.submission().resultDisposition()).isEqualTo(ResultDisposition.PENDING);
            var noResultSet = awaitPhysicalDrain(write, deadline);
            assertThat(noResultSet.state()).isEqualTo("FINISHED");
            assertThat(noResultSet.resultDisposition()).isEqualTo(ResultDisposition.NONE);
            assertThat(noResultSet.resultEndpoint()).isNull();
            assertThat(processes.activeTenantReservations()).isZero();
        }
    }

    @Test
    void finalFlightEofPrecedesLogicalCancellationAndResourceRetirement() {
        long deadline = System.currentTimeMillis() + Duration.ofSeconds(60).toMillis();
        var previous = new HashSet<String>();
        processes.reports().deliveries().forEach(delivery -> previous.add(delivery.report().queryId()));
        try (var client = processes.coordinatorClientBuilder().build();
             var hold = processes.reports().holdReports(report ->
                     "FINISHED".equals(report.state()) && !previous.contains(report.queryId()))) {
            var read = client.beginQuery("SELECT CAST(42 AS BIGINT)", Map.of());
            var endpoint = ProcessQueryResults.awaitResult(read, deadline);
            try (var cursor = client.openResult(endpoint, deadline)) {
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.value(0)).isEqualTo(42L);
                assertThat(cursor.next()).isFalse();
            }
            var beforeCancel = client.getQueryStatus(read.submission().queryId());
            assertThat(beforeCancel.state()).isEqualTo("RUNNING");
            assertThat(beforeCancel.drained()).isFalse();
            assertThat(processes.activeTenantReservations()).isOne();
            assertThat(read.cancel()).isEqualTo(CancelOutcome.CANCEL_ACCEPTED);
            hold.close();
            var cancelled = awaitPhysicalDrain(read, deadline);
            assertThat(cancelled.state()).isEqualTo("CANCELLED");
            assertThat(processes.activeTenantReservations()).isZero();
        }
    }

    private static QueryStatusResponse awaitPhysicalDrain(QueryExecution query, long deadline) {
        QueryStatusResponse status;
        do {
            status = query.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        } while (!Boolean.TRUE.equals(status.drained()));
        return status;
    }

    private static void exerciseTwoWorkerAndRestart() throws Exception {
        long coordinatorPid = processes.coordinatorPid();
        long firstPid = processes.pid("local-worker-1");
        long secondPid = processes.pid("local-worker-2");
        assertThat(Set.of(coordinatorPid, firstPid, secondPid, ProcessHandle.current().pid()))
                .hasSize(4);

        var baseline = processes.query(joinSql(), ResultProtocol.GRPC_TLS);
        assertExactRows(baseline.output());
        assertBothWorkersFinishedAndDrained(baseline.queryId());

        var unqualified = joinSql().replace("spec_catalog.default.", "");
        var scoped = processes.requireSuccessfulExecution(
                processes.executeSql(unqualified, ResultProtocol.GRPC_TLS, Duration.ofMinutes(5),
                        Map.of("catalog", "spec_catalog", "schema", "default")),
                ResultDisposition.STREAM, ResultProtocol.GRPC_TLS);
        assertExactRows(scoped.output());
        assertBothWorkersFinishedAndDrained(scoped.queryId());
        org.slf4j.LoggerFactory.getLogger(IndependentLocalProcessesE2ETest.class)
                .info("CLI scoped join query={} baseline={} rows=10", scoped.queryId(), baseline.queryId());

        processes.stopAndRestartFirstWorker();
        assertThat(processes.coordinatorPid()).isEqualTo(coordinatorPid);
        assertThat(processes.pid("local-worker-1")).isNotEqualTo(firstPid);
        assertThat(processes.pid("local-worker-2")).isEqualTo(secondPid);
        var afterRestart = processes.query(joinSql(), ResultProtocol.GRPC_TLS);
        assertExactRows(afterRestart.output());
        assertBothWorkersFinishedAndDrained(afterRestart.queryId());
        Awaitility.await("persisted tenant query owner release")
                .atMost(Duration.ofSeconds(60))
                .until(() -> processes.activeTenantReservations() == 0);
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private static void assertBothWorkersFinishedAndDrained(String queryId) {
        Awaitility.await("two real Native Worker terminal receipts for " + queryId)
                .pollInterval(Duration.ofMillis(200)).atMost(Duration.ofSeconds(60))
                .until(() -> {
                    Set<String> workers = new HashSet<>();
                    Set<Integer> stages = new HashSet<>();
                    for (var delivery : processes.reports().deliveries()) {
                        var report = delivery.report();
                        if (!queryId.equals(report.queryId())
                                || !"FINISHED".equals(report.state())
                                || report.canonicalTaskReport() == null
                                || delivery.response().get() == null
                                || delivery.response().get().statusCode() != 200) continue;
                        TaskReport canonical = TaskReport.parseFrom(report.canonicalTaskReport());
                        if (!canonical.getAttempt().getTaskId().equals(report.taskId())
                                || !canonical.getAttempt().getQueryOrJobId().equals(queryId)
                                || canonical.getAttempt().getStageId() != report.stageId()
                                || canonical.getAttempt().getPartitionId() != report.partitionId()
                                || canonical.getState() != TaskState.TASK_STATE_FINISHED
                                || canonical.getExecutionDrainState()
                                        != ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED) {
                            continue;
                        }
                        workers.add(report.workerId());
                        stages.add(report.stageId());
                    }
                    return workers.containsAll(Set.of("local-worker-1", "local-worker-2"))
                            && stages.size() >= 2;
                });
        assertThat(processes.status(queryId).state()).isEqualTo("FINISHED");
    }

    private static List<List<String>> outputRows(String output) {
        List<List<String>> rows = new ArrayList<>();
        boolean headerSeen = false;
        for (String line : output.split("\\R")) {
            if (!line.startsWith("|")) continue;
            if (!headerSeen) {
                headerSeen = true;
                continue;
            }
            String[] cells = line.split("\\|", -1);
            List<String> values = Arrays.stream(cells, 1, cells.length - 1)
                    .map(String::trim).toList();
            rows.add(values);
        }
        return rows;
    }

    private static void assertExactRows(String output) {
        var rows = outputRows(output);
        assertThat(output).contains("10 rows");
        assertThat(rows).hasSize(10);
        for (int index = 0; index < 10; index++) {
            int id = 79 - index;
            assertThat(rows.get(index)).containsExactly(Integer.toString(id),
                    Integer.toString(id), "label-" + id, "region-" + (id % 4));
        }
    }

    private static String joinSql() {
        return "SELECT o.id, MAX(o.score) AS score, c.label, r.region FROM "
                + orders + " o JOIN " + customers + " c ON o.id = c.id "
                + "JOIN " + regions + " r ON o.id = r.id "
                + "GROUP BY o.id, c.label, r.region ORDER BY score DESC LIMIT 10";
    }

    private static void seedTables() throws Exception {
        processes.command("CREATE TABLE " + orders + " (id BIGINT, score BIGINT)", ResultProtocol.GRPC_TLS);
        processes.command("CREATE TABLE " + customers + " (id BIGINT, label VARCHAR)", ResultProtocol.GRPC_TLS);
        processes.command("CREATE TABLE " + regions + " (id BIGINT, region VARCHAR)", ResultProtocol.GRPC_TLS);
        for (int file = 0; file < 8; file++) {
            StringBuilder ordersInsert = new StringBuilder("INSERT INTO " + orders + " VALUES ");
            StringBuilder customersInsert = new StringBuilder("INSERT INTO " + customers + " VALUES ");
            StringBuilder regionsInsert = new StringBuilder("INSERT INTO " + regions + " VALUES ");
            for (int offset = 0; offset < 10; offset++) {
                int id = file * 10 + offset;
                if (offset > 0) {
                    ordersInsert.append(',');
                    customersInsert.append(',');
                    regionsInsert.append(',');
                }
                ordersInsert.append('(').append(id).append(',').append(id).append(')');
                customersInsert.append('(').append(id).append(", 'label-")
                        .append(id).append("')");
                regionsInsert.append('(').append(id).append(", 'region-")
                        .append(id % 4).append("')");
            }
            processes.command(ordersInsert.toString(), ResultProtocol.GRPC_TLS);
            processes.command(customersInsert.toString(), ResultProtocol.GRPC_TLS);
            processes.command(regionsInsert.toString(), ResultProtocol.GRPC_TLS);
        }
    }
}
