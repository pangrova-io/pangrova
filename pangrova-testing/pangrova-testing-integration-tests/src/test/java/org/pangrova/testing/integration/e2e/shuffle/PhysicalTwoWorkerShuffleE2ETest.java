package org.pangrova.testing.integration.e2e.shuffle;

import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.parquet.Parquet;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.TestReporter;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.write.IcebergDeleteWriter;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.v2.BuildKeyRange;
import org.pangrova.protocol.v2.BuildKeySummary;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.OperatorStats;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.query.profiling.enums.RuntimeFilterOutcome;
import org.pangrova.query.profiling.OperatorStatsSource.Attempt;
import org.pangrova.query.profiling.OperatorStatsSource.ObjectReads;
import org.pangrova.query.profiling.OperatorStatsSource.RuntimeFilterWait;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.types.value.TypedRow;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;

/** SQL-to-Native shuffle across two distinct Worker JVMs and result servers. */
class PhysicalTwoWorkerShuffleE2ETest extends SqlE2ETestBase {

    private static final String SECOND_WORKER_ID = "e2e-worker-2-process";
    private static final long MIN_TASK_MEMORY_BYTES = 64L * 1024 * 1024;
    private static final String CATALOG = "iceberg_catalog";
    private static final String SCHEMA = "default";

    private static Process secondWorker;
    private static Path workerConfig;
    private static Path workerLog;
    private static Path workerSpillDirectory;
    private static String orders;
    private static String decimalOrders;
    private static String customers;
    private static String regions;

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.icebergLocal(
                CATALOG, SCHEMA, icebergWarehouse().toString()));
    }

    @BeforeAll
    static void startPhysicalSecondWorker() throws Exception {
        registerTestConnectors(List.of(ConnectorTestConfig.icebergLocal(
                CATALOG, SCHEMA, icebergWarehouse().toString())));
        String suffix = Long.toHexString(System.nanoTime());
        orders = CATALOG + "." + SCHEMA + ".two_worker_orders_" + suffix;
        decimalOrders = CATALOG + "." + SCHEMA + ".two_worker_decimal_" + suffix;
        customers = CATALOG + "." + SCHEMA + ".two_worker_customers_" + suffix;
        regions = CATALOG + "." + SCHEMA + ".two_worker_regions_" + suffix;
        seedTablesBeforeSecondWorkerJoins();
        seedDecimalTable();

        workerConfig = Files.createTempFile("pangrova-physical-worker-", ".yml");
        // The same Surefire evidence artifact must retain the actual child Worker logs.
        Path reportDirectory = Files.createDirectories(Path.of("target", "surefire-reports"));
        workerLog = Files.createTempFile(reportDirectory, "pangrova-physical-worker-", ".log");
        workerSpillDirectory = Files.createTempDirectory("pangrova-physical-shuffle-spill-");
        String routableHost = workerAdvertisedHost();
        assertThat(InetAddress.getByName(routableHost).isLoopbackAddress())
                .as("both physical Workers must advertise a peer-reachable host")
                .isFalse();
        Files.writeString(workerConfig, """
                worker:
                  id: "%s"
                  host: "%s"
                  advertised-host: "%s"
                  port: 0
                  coordinator-url: "http://127.0.0.1:%d"
                  heartbeat-interval: "1s"
                  internal-auth-secret: "%s"
                  transport:
                    port: 0
                  shuffle:
                    service:
                      spill-bytes: 268435456
                      spill-directory: "%s"
                  cdc:
                    enabled: false
                """.formatted(SECOND_WORKER_ID, routableHost, routableHost,
                coordinatorHttpPort(),
                E2E_INTERNAL_AUTH_SECRET, workerSpillDirectory.toAbsolutePath()));
        Path java = Path.of(System.getProperty("java.home"), "bin", "java");
        // Distribution verification supplies the ordered Worker-only runtime. Reactor tests
        // run before packaging and use Surefire's resolved classpath for the child JVM.
        String childClasspath = System.getProperty("pangrova.e2e.worker.classpath",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")));
        if (childClasspath.isBlank()) {
            throw new IllegalArgumentException("The physical Worker classpath is empty");
        }
        secondWorker = new ProcessBuilder(
                java.toString(),
                "-Xmx768m", "-XX:MaxDirectMemorySize=768m",
                "-Dio.netty.maxDirectMemory=0",
                "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "--add-opens=java.base/java.lang=ALL-UNNAMED",
                "--add-opens=java.base/java.util=ALL-UNNAMED",
                "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
                "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
                "-cp", childClasspath,
                "org.pangrova.server.worker.bootstrap.PangrovaWorkerMain",
                "--config", workerConfig.toString())
                .redirectErrorStream(true)
                .redirectOutput(workerLog.toFile())
                .start();
        Awaitility.await("second physical Worker resource heartbeat")
                .atMost(Duration.ofSeconds(90))
                .pollInterval(Duration.ofMillis(100))
                .until(() -> {
                    if (!secondWorker.isAlive()) {
                        throw new IllegalStateException("Second Worker exited: " + workerLogTail());
                    }
                    WorkerInfo worker = workerManager.getWorker(SECOND_WORKER_ID);
                    return worker != null
                            && worker.healthState() == HealthState.ACTIVE
                            && worker.availableMemoryBytes() >= MIN_TASK_MEMORY_BYTES;
                });
        WorkerInfo first = workerManager.getWorker(WORKER_ID);
        WorkerInfo second = workerManager.getWorker(SECOND_WORKER_ID);
        assertThat(secondWorker.pid()).isNotEqualTo(ProcessHandle.current().pid());
        assertThat(first.httpPort()).isNotEqualTo(second.httpPort());
        assertThat(first.resultServerPort()).isNotEqualTo(second.resultServerPort());
        assertThat(first.resultServerPort()).isPositive();
        assertThat(second.resultServerPort()).isPositive();
        assertThat(second.availableMemoryBytes()).isGreaterThanOrEqualTo(
                MIN_TASK_MEMORY_BYTES);
    }

    @AfterAll
    static void stopPhysicalSecondWorker() throws Exception {
        if (secondWorker != null && secondWorker.isAlive()) {
            secondWorker.destroy();
            if (!secondWorker.waitFor(10, java.util.concurrent.TimeUnit.SECONDS)) {
                secondWorker.destroyForcibly();
                secondWorker.waitFor();
            }
        }
        if (secondWorker != null && workerManager != null) {
            workerManager.removeWorker(SECOND_WORKER_ID);
        }
        if (workerConfig != null) {
            Files.deleteIfExists(workerConfig);
        }
        // Preserve the child log as diagnostic evidence, including actual terminal reports and
        // memory admission reasons. Only the temporary configuration/spill directory is removed.
        if (workerSpillDirectory != null) {
            Files.deleteIfExists(workerSpillDirectory);
        }
    }

    @Test
    void joinAndGlobalTopKUseBothPhysicalWorkers() {
        var expected = Set.of(workerManager.getWorker(WORKER_ID).workerExecutionIdentity().toProto(),
                workerManager.getWorker(SECOND_WORKER_ID).workerExecutionIdentity().toProto());
        var drainedWorkers = new ConcurrentHashMap<String, Set<WorkerExecutionIdentity>>();
        var capture = new AtomicReference<>(drainedWorkers);
        taskTracker.addExecutionDrainListener(receipt -> {
            var targets = capture.get();
            if (targets != null
                    && receipt.getExecutionDrainState() == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED) {
                var attempt = receipt.getAttempt();
                targets.computeIfAbsent(attempt.getQueryOrJobId(), ignored -> ConcurrentHashMap.newKeySet())
                        .add(attempt.getWorkerExecutionIdentity());
            }
        });
        try {
            requireDistributedResultAndDrain(drainedWorkers, expected);
        } finally {
            capture.set(null);
        }
    }

    @Test
    void scalarAggregatesReduceOnEachScanWorkerBeforeGather() {
        var result = executeWithScanAggregates("SELECT COUNT(*) AS total, "
                + "COUNT(CASE WHEN score >= 40 THEN score END) AS matched, "
                + "MIN(score) FILTER (WHERE score >= 80) AS no_match, MAX(score) AS highest FROM " + orders);
        assertThat(result.rows()).singleElement().satisfies(row -> {
            assertThat(row.getLong("total")).isEqualTo(80L);
            assertThat(row.getLong("matched")).isEqualTo(40L);
            assertThat(row.getRaw("no_match")).isNull();
            assertThat(row.getLong("highest")).isEqualTo(79L);
        });
        assertThat(result.scannedRows()).isEqualTo(80);
        assertThat(result.localAggregates()).allSatisfy(stat -> assertThat(stat.getOutputRows()).isOne());
    }

    @Test
    void scalarSubqueryEnforcesOneRowAcrossBothPhysicalWorkers() {
        Set<String> existing = new HashSet<>(queryManager.getStateMachines().keySet());
        var error = sqlRunner.executeExpectingError("SELECT (SELECT score FROM " + orders
                + " WHERE MOD(score, 50) = 0) AS amount FROM " + regions + " WHERE id = 0");
        assertThat(error.message()).contains("Expected single row of input");
        Set<String> issued = new HashSet<>(queryManager.getStateMachines().keySet());
        issued.removeAll(existing);
        assertThat(issued).hasSize(1);
        String queryId = issued.iterator().next();
        Awaitility.await("both physical Workers release the scalar subquery")
                .atMost(Duration.ofSeconds(90))
                .ignoreExceptionsInstanceOf(IllegalStateException.class)
                .untilAsserted(() -> {
                    taskTracker.requireQueryExecutionDrained(queryId);
                    assertThat(queryManager.getStateMachines().get(queryId).physicalCleanupApplied()).isTrue();
                    var profile = queryProfileService().getProfile(queryId, E2E_USER_PRINCIPAL);
                    assertThat(profile).isPresent();
                    var graph = profile.orElseThrow().executionGraph();
                    assertThat(graph).isNotNull();
                    assertThat(graph.exchanges()).isNotEmpty();
                    assertThat(profile.orElseThrow().attempts()).extracting(attempt -> attempt.workerId())
                            .contains(WORKER_ID, SECOND_WORKER_ID);
                });
        assertThat(secondWorker.isAlive()).isTrue();
    }

    @Test
    void decimalAvgKeepsTheNativeExactScaleAcrossTwoWorkers() {
        var result = executeWithScanAggregates(
                "SELECT AVG(CAST(score AS DECIMAL(22,7))) AS mean, "
                        + "AVG(CAST(score AS DECIMAL(9,2))) AS short_mean FROM " + decimalOrders, "PartialAggregation");
        assertThat(result.scannedRows()).isEqualTo(800);
        assertThat(result.rows()).singleElement().satisfies(row -> {
            assertThat(row.getRaw("mean")).isEqualTo(new java.math.BigDecimal("399.5000000"));
            assertThat(row.getRaw("short_mean")).isEqualTo(new java.math.BigDecimal("399.50"));
        });
    }

    @Test
    void decimalSumAndAvgShareOneTypedStageAndKeepNullableStates(TestReporter metrics) throws SQLException {
        try (var connection = stateStoreDataSource().getConnection(); var statement = connection.createStatement()) {
            statement.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public");
        }
        String catalogTemplate = "SELECT name, type, provider, state, properties, comment, allowed_tenants,"
                + "%FROM catalog_definitions WHERE name=$1";
        String roleTemplate = "SELECT registered.role_name FROM pangrova_roles registered%";
        String grantTemplate = "SELECT grant_id, role_name, privilege,%FROM security_grants WHERE role_name = ANY%";
        String subjectTemplate = "WITH effective AS (%SELECT registered.role_name%LEFT JOIN security_grants grants%";
        String identityTemplate = "SELECT name, incarnation_id, revision FROM catalog_definitions WHERE name=$1";
        String tableNameTemplate = "SELECT table_id, catalog_name, schema_name, table_name, %"
                + "FROM table_control_registry WHERE state <>%FROM table_control_name_reservation%";
        long tableReadsBefore = statementCalls(tableNameTemplate);
        String admissionTemplate = "SELECT control.*, catalog.incarnation_id AS observed_catalog_incarnation%";
        long readAdmissionBefore = statementCalls(admissionTemplate);
        String fullOwnerTemplate = "SELECT table_id, catalog_name, schema_name, table_name,%"
                + "FROM table_control_registry WHERE table_id%$1";
        String compactOwnerTemplate = "SELECT %FROM table_control_name_reservation reservation%"
                + "JOIN table_control_registry control%JOIN catalog_definitions catalog%";
        long joinedBefore = statementCalls(READ_POLICY_SNAPSHOT);
        long fullOwnerBefore = statementCalls(fullOwnerTemplate);
        long compactOwnerBefore = statementCalls(compactOwnerTemplate);
        long identityBefore = statementCalls(identityTemplate);
        long catalogBefore = statementCalls(catalogTemplate);
        long rolesBefore = statementCalls(roleTemplate);
        long grantsBefore = statementCalls(grantTemplate);
        long subjectBefore = statementCalls(subjectTemplate);
        String sql = decimalStateSql(decimalOrders);
        var result = executeWithScanAggregates(sql, "PartialAggregation");
        assertThat(statementCalls(catalogTemplate) - catalogBefore)
                .as("full catalog descriptor reads for one physical query").isZero();
        assertThat(statementCalls(identityTemplate) - identityBefore)
                .as("separate catalog deployment reads for one physical query").isZero();
        assertThat(statementCalls(tableNameTemplate) - tableReadsBefore)
                .as("separate table registration reads for one physical query").isZero();
        assertThat(statementCalls(admissionTemplate) - readAdmissionBefore)
                .as("joined table and catalog admissions for one physical query").isOne();
        assertThat(statementCalls(READ_POLICY_SNAPSHOT) - joinedBefore)
                .as("authoritative table policy snapshot reads for one physical query").isOne();
        assertThat(statementCalls(fullOwnerTemplate) - fullOwnerBefore)
                .as("complete table control records used for current owner checks").isZero();
        assertThat(statementCalls(compactOwnerTemplate) - compactOwnerBefore)
                .as("two snapshot binding checks and checks before and after split enumeration").isEqualTo(4);
        assertThat(statementCalls(roleTemplate) - rolesBefore)
                .as("separate effective role reads during protected query planning").isZero();
        assertThat(statementCalls(grantTemplate) - grantsBefore)
                .as("separate grant reads during protected query planning").isZero();
        assertThat(statementCalls(subjectTemplate) - subjectBefore)
                .as("joined role and grant reads during protected query planning").isOne();
        assertThat(result.scannedRows()).isEqualTo(800);
        assertThat(result.exchangeRows()).isPositive().isLessThan(result.scannedRows());
        assertThat(result.exchangeBytes()).isPositive();
        assertThat(result.rows()).singleElement().satisfies(row -> {
            assertThat(row.getRaw("total")).isEqualTo(new java.math.BigDecimal("319600.0000000"));
            assertThat(row.getRaw("mean")).isEqualTo(new java.math.BigDecimal("1.50"));
            assertThat(row.getRaw("empty_total")).isNull();
        });
        org.slf4j.LoggerFactory.getLogger(PhysicalTwoWorkerShuffleE2ETest.class).info(
                "event=decimal_aggregate_exchange scans={} stateRows={} payloadBytes={}",
                result.scannedRows(), result.exchangeRows(), result.exchangeBytes());
        metrics.publishEntry(Map.of("scan_rows", Long.toString(result.scannedRows()),
                "state_rows", Long.toString(result.exchangeRows()),
                "shuffle_payload_bytes", Long.toString(result.exchangeBytes())));
    }

    @Test
    void decimalAggregateKeepsRawPagesForSmallInput() {
        var result = executeWithScanAggregates(decimalStateSql(orders), false);
        assertThat(result.scannedRows()).isEqualTo(80);
        assertThat(result.exchangeRows()).isEqualTo(80);
        assertThat(result.exchangeBytes()).isPositive();
        assertThat(result.rows()).singleElement().satisfies(row -> {
            assertThat(row.getRaw("total")).isEqualTo(new java.math.BigDecimal("3160.0000000"));
            assertThat(row.getRaw("mean")).isEqualTo(new java.math.BigDecimal("1.50"));
            assertThat(row.getRaw("empty_total")).isNull();
        });
    }

    private static long statementCalls(String template) throws SQLException {
        try (var connection = stateStoreDataSource().getConnection(); var statement = connection.prepareStatement("""
                SELECT COALESCE(SUM(calls), 0)
                FROM public.pg_stat_statements
                WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
                  AND toplevel AND query LIKE ?
                """)) {
            statement.setString(1, template);
            try (var result = statement.executeQuery()) {
                assertThat(result.next()).isTrue();
                return result.getLong(1);
            }
        }
    }

    private static String decimalStateSql(String table) {
        String decimal = "CAST(score AS DECIMAL(22,7))";
        return "SELECT SUM(" + decimal + ") AS total, "
                + "AVG(CAST(score AS DECIMAL(9,2))) FILTER (WHERE score < 4) AS mean, "
                + "SUM(" + decimal + ") FILTER (WHERE score < 0) AS empty_total FROM " + table;
    }

    @Test
    void decimalSumMergesOppositeOverflowStatesAcrossWorkers() {
        String maximum = "99999999999999999999999999999999999999";
        String decimal = "CASE WHEN score < 400 THEN CAST('" + maximum + "' AS DECIMAL(38,0))"
                + " ELSE CAST('-" + maximum + "' AS DECIMAL(38,0)) END";
        var result = executeWithScanAggregates("SELECT SUM(" + decimal + ") AS total FROM " + decimalOrders,
                "PartialAggregation");
        assertThat(result.scannedRows()).isEqualTo(800);
        assertThat(result.exchangeRows()).isPositive().isLessThan(result.scannedRows());
        assertThat(result.exchangeBytes()).isPositive();
        assertThat(result.rows()).singleElement().satisfies(row ->
                assertThat(row.getRaw("total")).isEqualTo(java.math.BigDecimal.ZERO));
    }

    @Test
    void decimalAvgSupportsFiltersEmptyInputAndMixedAggregates() {
        var result = executeWithDrainedReports("SELECT "
                + "AVG(CAST(score AS DECIMAL(22,7))) FILTER (WHERE score < 4) AS sampled_mean, "
                + "AVG(CAST(score AS DECIMAL(22,7))) FILTER (WHERE score < 0) AS empty_mean, "
                + "COUNT(*) AS row_count FROM " + orders);
        assertThat(result.rows()).singleElement().satisfies(row -> {
            assertThat(row.getRaw("sampled_mean")).isEqualTo(new java.math.BigDecimal("1.5000000"));
            assertThat(row.getRaw("empty_mean")).isNull();
            assertThat(row.getRaw("row_count")).isEqualTo(80L);
        });

        var empty = executeWithDrainedReports(
                "SELECT AVG(CAST(score AS DECIMAL(22,7))) AS mean FROM " + orders + " WHERE score < 0");
        assertThat(empty.rows()).singleElement().satisfies(row -> assertThat(row.getRaw("mean")).isNull());
    }

    @Test
    void observedLowCardinalityGroupsReduceBeforeHashExchange(TestReporter metrics) {
        StringBuilder insert = new StringBuilder("INSERT INTO " + regions + " VALUES (1000, NULL)");
        for (int row = 0; row < 80; row++) {
            insert.append(", (").append(1001 + row).append(", 'region-").append(row % 4).append("')");
        }
        sqlRunner.execute(insert.toString());
        var observed = sqlRunner.execute("SELECT COUNT(*) AS rows, COUNT(DISTINCT region) AS ndv, "
                + "COUNT(region) AS nonnull FROM " + regions).get(0);
        long rows = observed.getLong("rows");
        var groups = new TableStatistics.ColumnStatistics(rows - observed.getLong("nonnull"),
                observed.getLong("ndv"), null, null, -1);
        var analyzed = sqlRunner.execute("ANALYZE TABLE " + regions).get(0);
        assertThat(analyzed.getLong("row_count")).isEqualTo(rows);
        metadataBootstrap.catalogRegistry().tableStatistics().record(CATALOG, SCHEMA,
                regions.substring(regions.lastIndexOf('.') + 1), new TableStatistics(rows, -1, Map.of("region", groups)),
                "ANALYZE", analyzed.getString("version_token"));

        var result = executeWithScanAggregates(
                "SELECT region, COUNT(*) AS total, MAX(id) AS highest FROM " + regions + " GROUP BY region");
        assertThat(result.rows()).hasSize(5).allSatisfy(row -> {
            String region = row.getString("region");
            if (region == null) {
                assertThat(row.getLong("total")).isEqualTo(1L);
                assertThat(row.getLong("highest")).isEqualTo(1000L);
            } else {
                assertThat(row.getLong("total")).isEqualTo(40L);
                assertThat(row.getLong("highest")).isEqualTo(1077L + Integer.parseInt(region.substring(7)));
            }
        });
        long shuffledRows = result.localAggregates().stream().mapToLong(OperatorStats::getOutputRows).sum();
        assertThat(result.scannedRows()).isEqualTo(161);
        assertThat(shuffledRows).isBetween(5L, 5L * result.localAggregates().size()).isLessThan(result.scannedRows());
        metrics.publishEntry(Map.of("scan_rows", Long.toString(result.scannedRows()),
                "partial_shuffle_rows", Long.toString(shuffledRows)));
    }

    @Test
    void observedLowCardinalityCompositeGroupsReduceBeforeHashExchange(TestReporter metrics) {
        String table = orders + "_joint_groups";
        sqlRunner.executeDdl("CREATE TABLE " + table + " (id BIGINT, region VARCHAR, segment VARCHAR)");
        var regionLabels = List.of("'east'", "'east'", "'west'", "NULL");
        var segmentLabels = List.of("'retail'", "NULL", "'retail'", "'wholesale'");
        for (int first = 0; first < 192; first += 48) {
            String values = java.util.stream.IntStream.range(first, first + 48)
                    .mapToObj(id -> "(" + id + ", " + regionLabels.get(id % 4) + ", " + segmentLabels.get(id % 4) + ")")
                    .collect(java.util.stream.Collectors.joining(", "));
            sqlRunner.execute("INSERT INTO " + table + " VALUES " + values);
        }
        String sql = "SELECT region, segment, COUNT(*) AS total, MIN(id) AS lowest, MAX(id) AS highest FROM "
                + table + " GROUP BY region, segment";
        var raw = executeWithScanAggregates(sql, false);
        var observed = sqlRunner.execute("SELECT COUNT(*) AS rows, COUNT(DISTINCT region) AS r_ndv, "
                + "COUNT(region) AS r_nonnull, COUNT(DISTINCT segment) AS s_ndv, COUNT(segment) AS s_nonnull FROM "
                + table).get(0);
        long rows = observed.getLong("rows");
        Map<String, TableStatistics.ColumnStatistics> columns = Map.of(
                "region", new TableStatistics.ColumnStatistics(rows - observed.getLong("r_nonnull"),
                        observed.getLong("r_ndv"), null, null, -1),
                "segment", new TableStatistics.ColumnStatistics(rows - observed.getLong("s_nonnull"),
                        observed.getLong("s_ndv"), null, null, -1));
        var analyzed = sqlRunner.execute("ANALYZE TABLE " + table).get(0);
        assertThat(analyzed.getLong("row_count")).isEqualTo(rows);
        metadataBootstrap.catalogRegistry().tableStatistics().record(CATALOG, SCHEMA,
                table.substring(table.lastIndexOf('.') + 1), new TableStatistics(rows, -1, columns),
                "ANALYZE", analyzed.getString("version_token"));

        var planned = executeWithScanAggregates(sql);
        assertThat(planned.rows()).hasSize(4).allSatisfy(row -> {
            int group = Math.toIntExact(row.getLong("lowest"));
            assertThat(group).isBetween(0, 3);
            assertThat(row.getLong("total")).isEqualTo(48L);
            assertThat(row.getLong("highest")).isEqualTo(group + 188L);
            assertThat(row.getString("region")).isEqualTo(group == 3 ? null : regionLabels.get(group).replace("'", ""));
            assertThat(row.getString("segment")).isEqualTo(group == 1 ? null : segmentLabels.get(group).replace("'", ""));
        });
        assertThat(planned.rows()).containsExactlyInAnyOrderElementsOf(raw.rows());
        assertThat(raw.scannedRows()).isEqualTo(192);
        assertThat(planned.scannedRows()).isEqualTo(raw.scannedRows());
        assertThat(raw.exchangeRows()).isEqualTo(192);
        long aggregateRows = planned.localAggregates().stream().mapToLong(OperatorStats::getOutputRows).sum();
        assertThat(planned.exchangeRows()).isEqualTo(aggregateRows).isBetween(4L, 16L);
        metrics.publishEntry(Map.of("scan_rows", Long.toString(planned.scannedRows()),
                "raw_shuffle_rows", Long.toString(raw.exchangeRows()),
                "planned_shuffle_rows", Long.toString(planned.exchangeRows())));
        org.slf4j.LoggerFactory.getLogger(PhysicalTwoWorkerShuffleE2ETest.class).info(
                "event=composite_group_shuffle_rows raw={} stat_bound={} scan={} rawShuffleBytes={} "
                        + "plannedShuffleBytes={} rawTiming={} plannedTiming={}",
                raw.exchangeRows(), planned.exchangeRows(), planned.scannedRows(), raw.exchangeBytes(),
                planned.exchangeBytes(), raw.timing(), planned.timing());
    }

    @Test
    void renamingAnIdentityColumnDoesNotAddAProjectOperatorOnEitherWorker() {
        var plain = executeWithDrainedReports("SELECT score FROM " + decimalOrders + " ORDER BY score");
        var renamed = executeWithDrainedReports("SELECT score AS projected_score FROM " + decimalOrders
                + " ORDER BY score");
        var expected = LongStream.range(0, 800).boxed().toList();
        assertThat(plain.rows()).extracting(row -> row.getLong("score")).containsExactlyElementsOf(expected);
        assertThat(renamed.rows()).extracting(row -> row.getLong("projected_score"))
                .containsExactlyElementsOf(expected);
        for (var result : List.of(plain, renamed)) {
            assertThat(result.sourceReports(decimalOrders))
                    .extracting(report -> report.getAttempt().getWorkerExecutionIdentity())
                    .contains(workerManager.getWorker(WORKER_ID).workerExecutionIdentity().toProto(),
                            workerManager.getWorker(SECOND_WORKER_ID).workerExecutionIdentity().toProto());
        }
        assertThat(renamed.timing().projects()).isEqualTo(plain.timing().projects());
        org.slf4j.LoggerFactory.getLogger(PhysicalTwoWorkerShuffleE2ETest.class).info(
                "event=identity_column_projection rows={} plainTiming={} renamedTiming={}",
                expected.size(), plain.timing(), renamed.timing());
    }

    @Test
    void completedBuildPrunesPinnedIcebergPartitionsBeforeWorkerDispatch(TestReporter metrics) {
        String prefix = orders + "_filter";
        String probe = prefix + "_probe";
        String build = prefix + "_build";
        sqlRunner.executeDdl("CREATE TABLE " + probe + " (id BIGINT, payload BIGINT) PARTITIONED BY (id)");
        sqlRunner.executeDdl("CREATE TABLE " + build + " (id BIGINT)");
        String values = java.util.stream.IntStream.range(0, 40)
                .mapToObj(row -> "(" + row + ", " + (row + 100) + ")")
                .collect(java.util.stream.Collectors.joining(", "));
        sqlRunner.execute("INSERT INTO " + probe + " VALUES " + values);
        sqlRunner.execute("INSERT INTO " + build + " VALUES (13), (13), (14), (NULL)");

        String projected = "SELECT p.id, p.payload FROM " + probe + " p";
        String join = " JOIN " + build + " b ON ";
        String condition = "p.id = b.id ORDER BY p.id";
        // Read the measured partitions before the whole-table control can warm both of them.
        var pruned = executeWithDrainedReports(projected + join + condition);
        var unpruned = executeWithDrainedReports(projected + join + "ABS(p.id) = b.id ORDER BY p.id");
        var outer = executeWithDrainedReports(projected + " LEFT" + join + condition);
        assertThat(pruned.rows()).extracting(row -> row.getLong("id")).containsExactly(13L, 13L, 14L);
        assertThat(pruned.rows()).extracting(row -> row.getLong("payload")).containsExactly(113L, 113L, 114L);
        assertThat(unpruned.rows()).usingRecursiveComparison().isEqualTo(pruned.rows());
        assertThat(outer.rows()).hasSize(41);
        assertThat(outer.buildSummaries()).isEmpty();
        assertThat(outer.sourceSplits(probe)).isEqualTo(40L);
        assertThat(unpruned.buildSummaries()).isEmpty();
        assertThat(pruned.buildSummaries()).singleElement().satisfies(summary ->
                assertThat(summary.getRangesList()).containsExactly(buildKeyRange(13, 14)));
        assertThat(unpruned.sourceSplits(probe)).isEqualTo(40L);
        assertThat(pruned.sourceSplits(probe)).isEqualTo(2L);
        org.slf4j.LoggerFactory.getLogger(PhysicalTwoWorkerShuffleE2ETest.class).info(
                "event=runtime_filter_probe_comparison fullSplits={} filteredSplits={} fullBytes={} filteredBytes={}",
                unpruned.sourceSplits(probe), pruned.sourceSplits(probe),
                unpruned.sourceReadBytes(probe), pruned.sourceReadBytes(probe));
        assertThat(unpruned.sourceReadBytes(probe)).isGreaterThan(pruned.sourceReadBytes(probe));
        assertThat(pruned.sourceReadBytes(probe)).isPositive();
        metrics.publishEntry(Map.of("full_probe_splits", Long.toString(unpruned.sourceSplits(probe)),
                "filtered_probe_splits", Long.toString(pruned.sourceSplits(probe)),
                "full_probe_read_bytes", Long.toString(unpruned.sourceReadBytes(probe)),
                "filtered_probe_read_bytes", Long.toString(pruned.sourceReadBytes(probe))));

        String allNull = prefix + "_null_build";
        sqlRunner.executeDdl("CREATE TABLE " + allNull + " (id BIGINT)");
        sqlRunner.execute("INSERT INTO " + allNull + " VALUES (NULL)");
        var empty = executeWithDrainedReports(projected + " JOIN " + allNull + " b ON " + condition);
        assertThat(empty.rows()).isEmpty();
        assertThat(empty.sourceSplits(probe)).isZero();
        var emptyWait = empty.onlyRuntimeFilterWait();
        assertThat(emptyWait.outcome()).isEqualTo(RuntimeFilterOutcome.EMPTY_BUILD);
        assertThat(emptyWait.rangeCount()).isZero();
        assertThat(empty.buildSummaries()).singleElement().satisfies(summary ->
                assertThat(summary.getRangesList()).isEmpty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void separatedBuildRangesPruneOnlyMatchingProbePartitions(boolean oneBuildTask, TestReporter metrics) {
        String suffix = oneBuildTask ? "_single_sparse" : "_multi_sparse";
        String probe = orders + suffix + "_probe";
        String build = orders + suffix + "_build";
        sqlRunner.executeDdl("CREATE TABLE " + probe + " (id BIGINT, payload BIGINT) PARTITIONED BY (id)");
        sqlRunner.executeDdl("CREATE TABLE " + build + " (id BIGINT)");
        String values = java.util.stream.IntStream.range(0, 40)
                .mapToObj(row -> "(" + row + ", " + (row + 100) + ")")
                .collect(java.util.stream.Collectors.joining(", "));
        sqlRunner.execute("INSERT INTO " + probe + " VALUES " + values);
        String valuesBeforeGap = "(2), (2), (3)";
        String valuesAfterGap = "(35), (36), (NULL)";
        if (oneBuildTask) {
            sqlRunner.execute("INSERT INTO " + build + " VALUES " + valuesBeforeGap + ", " + valuesAfterGap);
        } else {
            sqlRunner.execute("INSERT INTO " + build + " VALUES " + valuesBeforeGap);
            sqlRunner.execute("INSERT INTO " + build + " VALUES " + valuesAfterGap);
        }

        String join = "SELECT p.id, p.payload FROM " + probe + " p JOIN " + build + " b ON ";
        // Measure the pruned read before the full scan can warm its file ranges.
        var pruned = executeWithDrainedReports(join + "p.id = b.id ORDER BY p.id");
        var unpruned = executeWithDrainedReports(join + "ABS(p.id) = b.id ORDER BY p.id");
        assertThat(pruned.rows()).extracting(row -> row.getLong("id")).containsExactly(2L, 2L, 3L, 35L, 36L);
        assertThat(pruned.rows()).extracting(row -> row.getLong("payload"))
                .containsExactly(102L, 102L, 103L, 135L, 136L);
        assertThat(unpruned.rows()).usingRecursiveComparison().isEqualTo(pruned.rows());
        assertThat(unpruned.buildSummaries()).isEmpty();
        assertThat(unpruned.runtimeFilterWaits()).isEmpty();
        var wait = pruned.onlyRuntimeFilterWait();
        assertThat(wait.outcome()).isEqualTo(RuntimeFilterOutcome.APPLIED);
        assertThat(wait.rangeCount()).isEqualTo(2);
        assertThat(wait.buildStageId()).isNotEqualTo(wait.probeStageId());
        assertThat(wait.finishedNanos()).isGreaterThanOrEqualTo(wait.startedNanos());
        long waitNanos = wait.finishedNanos() - wait.startedNanos();
        metrics.publishEntry("runtime_filter_wait_ns", Long.toString(waitNanos));
        org.slf4j.LoggerFactory.getLogger(PhysicalTwoWorkerShuffleE2ETest.class).info(
                "event=runtime_filter_wait_evidence oneBuildTask={} waitNanos={} fullSplits={} filteredSplits={} "
                        + "fullBytes={} filteredBytes={}", oneBuildTask, waitNanos,
                unpruned.sourceSplits(probe), pruned.sourceSplits(probe),
                unpruned.sourceReadBytes(probe), pruned.sourceReadBytes(probe));
        var lower = buildKeyRange(2, 3);
        var upper = buildKeyRange(35, 36);
        if (oneBuildTask) {
            assertThat(pruned.buildSummaries()).singleElement().satisfies(summary ->
                    assertThat(summary.getRangesList()).containsExactly(lower, upper));
        } else {
            assertThat(pruned.buildSummaries()).extracting(BuildKeySummary::getRangesList)
                    .containsExactlyInAnyOrder(List.of(lower), List.of(upper));
        }
        long fullSplits = unpruned.sourceSplits(probe);
        long filteredSplits = pruned.sourceSplits(probe);
        long fullBytes = unpruned.sourceReadBytes(probe);
        long filteredBytes = pruned.sourceReadBytes(probe);
        org.slf4j.LoggerFactory.getLogger(PhysicalTwoWorkerShuffleE2ETest.class).info(
                "event=sparse_build_probe oneBuildTask={} fullSplits={} filteredSplits={} fullBytes={} filteredBytes={}",
                oneBuildTask, fullSplits, filteredSplits, fullBytes, filteredBytes);
        metrics.publishEntry(Map.of("full_probe_splits", Long.toString(fullSplits),
                "filtered_probe_splits", Long.toString(filteredSplits), "full_probe_read_bytes", Long.toString(fullBytes),
                "filtered_probe_read_bytes", Long.toString(filteredBytes)));
        assertThat(fullSplits).isEqualTo(40);
        assertThat(filteredSplits).isEqualTo(4);
        assertThat(filteredBytes).isPositive().isLessThan(fullBytes);
    }

    @Test
    void anEligibleEqualityInAConjunctiveJoinPrunesBeforeDispatch() {
        String probe = orders + "_conjunctive_filter_probe";
        String build = orders + "_conjunctive_filter_build";
        sqlRunner.executeDdl("CREATE TABLE " + probe + " (id BIGINT, payload BIGINT) PARTITIONED BY (id)");
        sqlRunner.executeDdl("CREATE TABLE " + build + " (id BIGINT, payload BIGINT)");
        String values = java.util.stream.IntStream.range(0, 40)
                .mapToObj(row -> "(" + row + ", " + (row + 100) + ")")
                .collect(java.util.stream.Collectors.joining(", "));
        sqlRunner.execute("INSERT INTO " + probe + " VALUES " + values);
        sqlRunner.execute("INSERT INTO " + build + " VALUES "
                + "(2, 102), (2, 102), (2, 999), (35, 135), (36, 136), (NULL, 136), (36, NULL)");

        String join = "SELECT p.id, p.payload FROM " + probe + " p JOIN " + build + " b ON "
                + "ABS(p.payload) = b.payload AND ";
        var pruned = executeWithDrainedReports(join + "p.id = b.id ORDER BY p.id");
        var unpruned = executeWithDrainedReports(join + "ABS(p.id) = b.id ORDER BY p.id");

        assertThat(pruned.rows()).extracting(row -> row.getLong("id")).containsExactly(2L, 2L, 35L, 36L);
        assertThat(pruned.rows()).extracting(row -> row.getLong("payload")).containsExactly(102L, 102L, 135L, 136L);
        assertThat(unpruned.rows()).usingRecursiveComparison().isEqualTo(pruned.rows());
        assertThat(unpruned.sourceSplits(probe)).isEqualTo(40L);
        assertThat(pruned.sourceSplits(probe)).isEqualTo(3L);
        assertThat(pruned.sourceReadBytes(probe)).isPositive().isLessThan(unpruned.sourceReadBytes(probe));
        assertThat(pruned.onlyRuntimeFilterWait().outcome()).isEqualTo(RuntimeFilterOutcome.APPLIED);
        assertThat(pruned.buildSummaries()).singleElement().satisfies(summary ->
                assertThat(summary.getRangesList()).containsExactly(buildKeyRange(2, 2), buildKeyRange(35, 36)));
        org.slf4j.LoggerFactory.getLogger(PhysicalTwoWorkerShuffleE2ETest.class).info(
                "event=conjunctive_filter_physical_reads fullSplits={} filteredSplits={} fullBytes={} filteredBytes={}",
                unpruned.sourceSplits(probe), pruned.sourceSplits(probe),
                unpruned.sourceReadBytes(probe), pruned.sourceReadBytes(probe));
    }

    @Test
    void appliesBothEligibleBuildKeyDomains() {
        String probe = orders + "_two_key_probe";
        String build = orders + "_two_key_build";
        sqlRunner.executeDdl("CREATE TABLE " + probe
                + " (id BIGINT, tag BIGINT, payload BIGINT) PARTITIONED BY (id, tag)");
        sqlRunner.executeDdl("CREATE TABLE " + build + " (id BIGINT, tag BIGINT)");
        String probeValues = java.util.stream.IntStream.range(0, 320)
                .mapToObj(row -> "(" + (row / 40) + ", " + (row / 8 % 5) + ", " + row + ")")
                .collect(java.util.stream.Collectors.joining(", "));
        sqlRunner.execute("INSERT INTO " + probe + " VALUES " + probeValues);
        sqlRunner.execute("INSERT INTO " + build + " VALUES "
                + "(1, 1), (1, 3), (3, 1), (3, 3), (6, 1), (1, 1), (1, NULL), (NULL, 1)");

        String join = "SELECT p.id, p.tag, p.payload FROM " + probe + " p JOIN " + build + " b ON ";
        var both = executeWithDrainedReports(join + "p.id = b.id AND p.tag = b.tag ORDER BY p.id, p.payload");
        var idOnly = executeWithDrainedReports(join + "p.id = b.id AND ABS(p.tag) = b.tag ORDER BY p.id, p.payload");
        var tagOnly = executeWithDrainedReports(join + "ABS(p.id) = b.id AND p.tag = b.tag ORDER BY p.id, p.payload");

        assertThat(both.rows()).hasSize(48).usingRecursiveComparison().isEqualTo(idOnly.rows());
        assertThat(tagOnly.rows()).usingRecursiveComparison().isEqualTo(idOnly.rows());
        assertThat(both.sourceSplits(probe)).isEqualTo(6L);
        assertThat(both.buildSummaries()).hasSize(2);
        var wait = both.onlyRuntimeFilterWait();
        assertThat(wait.outcome()).isEqualTo(RuntimeFilterOutcome.APPLIED);
        assertThat(wait.rangeCount()).isEqualTo(5);
        assertThat(idOnly.sourceSplits(probe)).isEqualTo(15L);
        assertThat(tagOnly.sourceSplits(probe)).isEqualTo(16L);
        assertThat(both.sourceReadBytes(probe)).isPositive()
                .isLessThan(idOnly.sourceReadBytes(probe)).isLessThan(tagOnly.sourceReadBytes(probe));
        var logger = org.slf4j.LoggerFactory.getLogger(PhysicalTwoWorkerShuffleE2ETest.class);
        for (var sample : Map.of("both", both, "id_only", idOnly, "tag_only", tagOnly).entrySet()) {
            var query = sample.getValue();
            logger.info("event=multi_key_probe variant={} rows={} splits={} readerBytes={} profile={} summaries={}",
                    sample.getKey(), query.rows().size(), query.sourceSplits(probe), query.sourceReadBytes(probe),
                    query.runtimeFilterWaits(), query.buildSummaries());
        }
    }

    @Test
    void independentJoinBranchesPruneTheirOwnProbeSplits() {
        String probe = orders + "_branch_filter_probe";
        String build = orders + "_branch_filter_build";
        sqlRunner.executeDdl("CREATE TABLE " + probe + " (id BIGINT) PARTITIONED BY (id)");
        sqlRunner.executeDdl("CREATE TABLE " + build + " (id BIGINT, cohort INTEGER)");
        String probeValues = java.util.stream.IntStream.range(0, 40)
                .mapToObj(id -> "(" + id + ")")
                .collect(java.util.stream.Collectors.joining(", "));
        sqlRunner.execute("INSERT INTO " + probe + " VALUES " + probeValues);
        sqlRunner.execute("INSERT INTO " + build + " VALUES (2, 1), (2, 1), (3, 1), (35, 2), (36, 2), (NULL, 2)");

        String query = """
                SELECT 1 AS branch_id, COUNT(*) AS matches FROM %s p JOIN %s b ON %s = b.id WHERE b.cohort = 1
                UNION ALL
                SELECT 2 AS branch_id, COUNT(*) AS matches FROM %s p JOIN %s b ON %s = b.id WHERE b.cohort = 2
                ORDER BY branch_id
                """;
        var pruned = executeWithDrainedReports(query.formatted(probe, build, "p.id", probe, build, "p.id"));
        var unpruned = executeWithDrainedReports(query.formatted(probe, build, "ABS(p.id)", probe, build, "ABS(p.id)"));
        assertThat(pruned.rows()).extracting(row -> row.getLong("branch_id"), row -> row.getLong("matches"))
                .containsExactly(org.assertj.core.groups.Tuple.tuple(1L, 3L),
                        org.assertj.core.groups.Tuple.tuple(2L, 2L));
        assertThat(unpruned.rows()).usingRecursiveComparison().isEqualTo(pruned.rows());

        long fullSplits = unpruned.sourceSplits(probe);
        long filteredSplits = pruned.sourceSplits(probe);
        long fullBytes = unpruned.sourceReadBytes(probe);
        long filteredBytes = pruned.sourceReadBytes(probe);
        org.slf4j.LoggerFactory.getLogger(PhysicalTwoWorkerShuffleE2ETest.class).info(
                "event=independent_probe_filter_evidence fullSplits={} filteredSplits={} fullBytes={} filteredBytes={}",
                fullSplits, filteredSplits, fullBytes, filteredBytes);
        assertThat(fullSplits).isEqualTo(80);
        assertThat(filteredSplits).isEqualTo(4);
        assertThat(filteredBytes).isPositive().isLessThan(fullBytes);
        assertThat(unpruned.runtimeFilterWaits()).isEmpty();
        assertThat(pruned.runtimeFilterWaits()).hasSize(2).allSatisfy(wait -> {
            assertThat(wait.outcome()).isEqualTo(RuntimeFilterOutcome.APPLIED);
            assertThat(wait.rangeCount()).isOne();
        });
        assertThat(pruned.runtimeFilterWaits()).extracting(RuntimeFilterWait::probeStageId).doesNotHaveDuplicates();
    }

    @Test
    void topLevelUnionPaginationUsesTheGlobalOrder() {
        String union = "SELECT id FROM " + orders + " WHERE id IN (1, 4) "
                + "UNION ALL SELECT id FROM " + orders + " WHERE id IN (2, 3)";
        var page = executeWithDrainedReports(union + " ORDER BY id DESC LIMIT 2 OFFSET 1");
        var tail = executeWithDrainedReports(union + " ORDER BY id OFFSET 2");

        assertThat(page.rows()).extracting(row -> row.getLong("id")).containsExactly(3L, 2L);
        assertThat(tail.rows()).extracting(row -> row.getLong("id")).containsExactly(3L, 4L);
    }

    @Test
    void directProjectionReadsOnlyRequestedColumnsInBothPhysicalWorkers(TestReporter metrics) {
        var narrow = executeWithDrainedReports("SELECT id FROM " + orders + " ORDER BY id");
        var wide = executeWithDrainedReports("SELECT id, score FROM " + orders + " ORDER BY id");

        assertThat(narrow.rows()).extracting(row -> row.getLong("id"))
                .containsExactlyElementsOf(wide.rows().stream().map(row -> row.getLong("id")).toList());
        assertThat(narrow.rows()).hasSize(80);
        assertThat(narrow.sourceSplits(orders)).isEqualTo(wide.sourceSplits(orders)).isEqualTo(8);
        var workers = narrow.reports().stream().filter(report -> report.getCoverage().getSourceSnapshotsList()
                .stream().anyMatch(coverage -> coverage.getSourceId().equals(orders))).toList();
        assertThat(workers).extracting(report -> report.getAttempt().getWorkerExecutionIdentity())
                .contains(workerManager.getWorker(WORKER_ID).workerExecutionIdentity().toProto(),
                        workerManager.getWorker(SECOND_WORKER_ID).workerExecutionIdentity().toProto());
        assertThat(narrow.scanOutputBytes()).isPositive().isLessThan(wide.scanOutputBytes());
        var first = executeWithDrainedReports("SELECT id FROM " + orders + " ORDER BY id DESC LIMIT 5");
        assertThat(first.rows()).extracting(row -> row.getLong("id")).containsExactly(79L, 78L, 77L, 76L, 75L);
        var offset = executeWithDrainedReports("SELECT id FROM " + orders + " ORDER BY id DESC LIMIT 5 OFFSET 3");
        assertThat(offset.rows()).extracting(row -> row.getLong("id")).containsExactly(76L, 75L, 74L, 73L, 72L);
        metrics.publishEntry(Map.of("narrow_scan_output_bytes", Long.toString(narrow.scanOutputBytes()),
                "wide_scan_output_bytes", Long.toString(wide.scanOutputBytes()),
                "narrow_file_read_bytes", Long.toString(narrow.sourceReadBytes(orders)),
                "wide_file_read_bytes", Long.toString(wide.sourceReadBytes(orders))));
    }

    @Test
    void sparseParquetProjectionReadsOnlyItsFileRanges(TestReporter metrics) {
        String table = orders + "_projection";
        var definitions = new StringJoiner(", ");
        var expression = new StringJoiner(", ");
        definitions.add("id BIGINT");
        expression.add("id");
        for (int column = 0; column < 32; column++) {
            definitions.add("data_" + column + " BIGINT");
            expression.add("MOD(id*id*" + (104729 + column * 571)
                    + "+id*" + (65537 + column * 983) + ",2147483647)");
        }
        sqlRunner.executeDdl("CREATE TABLE " + table + " (" + definitions + ")");
        try {
            sqlRunner.execute("INSERT INTO " + table + " SELECT " + expression
                    + " FROM GENERATE_SERIES(1, 12000) AS s(id)");
            sqlRunner.execute("INSERT INTO " + table + " SELECT " + expression
                    + " FROM GENERATE_SERIES(12001, 24000) AS s(id)");
            var narrow = executeWithDrainedReports("SELECT id FROM " + table + " ORDER BY id");
            var wide = executeWithDrainedReports("SELECT * FROM " + table + " ORDER BY id");
            assertThat(narrow.rows()).hasSize(24000);
            assertThat(narrow.rows()).extracting(row -> row.getLong("id"))
                    .containsExactlyElementsOf(wide.rows().stream().map(row -> row.getLong("id")).toList());
            assertThat(narrow.sourceSplits(table)).isEqualTo(2).isEqualTo(wide.sourceSplits(table));
            long narrowBytes = narrow.sourceReadBytes(table);
            long wideBytes = wide.sourceReadBytes(table);
            assertThat(narrowBytes).as("sparse Parquet file bytes").isPositive().isLessThan(wideBytes / 4);
            metrics.publishEntry(Map.of("narrow_parquet_file_bytes", Long.toString(narrowBytes),
                    "wide_parquet_file_bytes", Long.toString(wideBytes)));


            var filtered = executeWithDrainedReports("SELECT id FROM " + table
                    + " WHERE data_0 BETWEEN 300000000 AND 400000000 ORDER BY id");
            assertThat(filtered.rows()).hasSize(1122).extracting(row -> row.getLong("id"))
                    .containsExactlyElementsOf(wide.rows().stream()
                            .filter(row -> row.getLong("data_0") >= 300000000L
                                    && row.getLong("data_0") <= 400000000L)
                            .map(row -> row.getLong("id")).toList());
            assertThat(filtered.sourceSplits(table)).isEqualTo(narrow.sourceSplits(table));
            long filteredBytes = filtered.sourceReadBytes(table);
            assertThat(filteredBytes).as("filtered Parquet file bytes").isPositive().isLessThan(wideBytes / 4);
            metrics.publishEntry("filtered_parquet_file_bytes", Long.toString(filteredBytes));
        } finally {
            sqlRunner.executeDdl("DROP TABLE " + table);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {4096, 32768})
    void oneIcebergParquetObjectUsesBothScanWorkersAndKeepsFileGlobalDeletes(int rowCount, TestReporter metrics)
            throws Exception {
        String name = "iceberg_ranges_" + Long.toHexString(System.nanoTime());
        String source = CATALOG + "." + SCHEMA + "." + name;
        sqlRunner.executeDdl("CREATE TABLE " + source + " (id BIGINT, payload VARCHAR)"
                + " TBLPROPERTIES ('format-version' = '2')");
        try {
            var metadata = (IcebergMetadata) metadataBootstrap.catalogRegistry().getCatalog(CATALOG)
                    .getMetadata(authenticatedCatalogSession(CATALOG));
            var table = metadata.catalog().loadTable(TableIdentifier.of(SCHEMA, name));
            table.updateProperties().set(TableProperties.SPLIT_SIZE, Long.toString(Long.MAX_VALUE)).commit();
            var writer = Parquet.writeData(table.io().newOutputFile(table.location() + "/data/one.parquet"))
                    .forTable(table).withSpec(table.spec()).createWriterFunc(GenericParquetWriter::create)
                    .set(TableProperties.PARQUET_COMPRESSION, "uncompressed")
                    .set(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "16384")
                    .set(TableProperties.PARQUET_ROW_GROUP_CHECK_MIN_RECORD_COUNT, "1")
                    .set(TableProperties.PARQUET_ROW_GROUP_CHECK_MAX_RECORD_COUNT, "1")
                    .<Record>build();
            try (writer) {
                for (long id = 0; id < rowCount; id++) {
                    var row = GenericRecord.create(table.schema());
                    row.setField("id", id);
                    row.setField("payload", Long.toHexString(id).repeat(48));
                    writer.write(row);
                }
            }
            var data = writer.toDataFile();
            table.newAppend().appendFile(data).commit();
            assertThat(data.splitOffsets()).hasSizeGreaterThan(3);
            assertThat(data.fileSizeInBytes()).isGreaterThan(96 * 1024L);
            var positions = rowCount == 4096 ? List.of(5L, 3000L) : LongStream.range(0, rowCount)
                    .filter(id -> (id & 1) == 1).boxed().toList();
            if (rowCount > 4096) {
                table.updateProperties().set(TableProperties.DELETE_PARQUET_COMPRESSION, "uncompressed").commit();
            }
            var deletes = IcebergDeleteWriter.buildPositionDeleteFile(table, data.location(), positions);
            assertThat(deletes.recordCount()).isEqualTo(positions.size());
            if (rowCount > 4096) {
                assertThat(deletes.fileSizeInBytes()).isGreaterThan(32 * 1024L);
            }
            table.newRowDelta().addDeletes(deletes).commit();
            try (var files = table.newScan().planFiles()) {
                assertThat(files).singleElement().satisfies(file -> {
                    assertThat(file.file().splitOffsets()).isEqualTo(data.splitOffsets());
                    assertThat(file.deletes()).hasSize(1);
                });
            }

            String sql = "SELECT id FROM " + source + " ORDER BY id";
            var whole = executeWithDrainedReports(sql);
            assertThat(whole.sourceSplits(source)).isOne();

            table.updateProperties().set(TableProperties.SPLIT_SIZE, "49152").commit();
            var ranged = executeWithDrainedReports(sql);
            assertThat(ranged.sourceSplits(source)).isGreaterThan(1);
            assertThat(ranged.reports()).filteredOn(TaskReport::hasNativeResultDelivery)
                    .singleElement().satisfies(report -> {
                        var delivery = report.getNativeResultDelivery();
                        assertThat(delivery.getPayloadBatches()).isPositive();
                        assertThat(delivery.hasFirstPayloadNanos()).isTrue();
                        assertThat(delivery.getFirstPayloadNanos()).isBetween(0L, delivery.getProducerEofNanos());
                        assertThat(delivery.getTransportCompleteNanos()).isGreaterThanOrEqualTo(
                                delivery.getProducerEofNanos());
                        assertThat(ranged.attempts()).filteredOn(attempt ->
                                attempt.taskId().equals(report.getAttempt().getTaskId()))
                                .singleElement().satisfies(attempt -> assertThat(attempt.nativeResultDelivery())
                                        .isEqualTo(new org.pangrova.query.profiling.OperatorStatsSource.ResultDelivery(
                                                delivery.getPayloadBatches(), delivery.getFirstPayloadNanos(),
                                                delivery.getProducerEofNanos(), delivery.getTransportCompleteNanos())));
                    });
            var scanReports = ranged.sourceReports(source);
            assertThat(scanReports).extracting(report -> report.getAttempt().getWorkerExecutionIdentity())
                    .contains(workerManager.getWorker(WORKER_ID).workerExecutionIdentity().toProto(),
                            workerManager.getWorker(SECOND_WORKER_ID).workerExecutionIdentity().toProto());
            var profileReads = ranged.attempts().stream().filter(attempt -> attempt.nativeObjectReads() != null)
                    .collect(java.util.stream.Collectors.toMap(Attempt::taskId, Attempt::nativeObjectReads));
            assertThat(scanReports).anySatisfy(report -> {
                assertThat(report.getNativeObjectReads().getReturnedBytes()).isPositive();
                assertThat(report.getNativeObjectReads().getPayloadCalls()).isPositive();
            });
            assertThat(scanReports).allSatisfy(report -> {
                assertThat(report.hasNativeObjectReads()).isTrue();
                var read = report.getNativeObjectReads();
                assertThat(read.getRequestedBytes()).isEqualTo(report.getUsage().getObjectStoreReadBytes());
                assertThat(read.getReturnedBytes()).isBetween(0L, read.getRequestedBytes());
                assertThat(read.getPayloadCalls() > 0).isEqualTo(read.getReturnedBytes() > 0);
                assertThat(read.getMetadataCalls()).isPositive();
                assertThat(read.getFailedCalls()).isZero();
                assertThat(profileReads).containsEntry(report.getAttempt().getTaskId(),
                        new ObjectReads(read.getRequestedBytes(), read.getReturnedBytes(), read.getPayloadCalls(),
                                read.getMetadataCalls(), read.getFailedCalls(), 0, 0, 0, 0, 0));
                assertThat(read.getS3SdkAttempts()).isZero();
                assertThat(read.getS3SdkRetries()).isZero();
                assertThat(read.getS3ResponseBodyBytes()).isZero();
            });
            var removed = new HashSet<>(positions);
            var expected = LongStream.range(0, rowCount).filter(id -> !removed.contains(id)).boxed().toList();
            assertThat(whole.rows()).extracting(row -> row.getLong("id")).containsExactlyElementsOf(expected);
            assertThat(ranged.rows()).extracting(row -> row.getLong("id")).containsExactlyElementsOf(expected);
            metrics.publishEntry(Map.of("manifest_row_groups", Integer.toString(data.splitOffsets().size()),
                    "range_splits", Long.toString(ranged.sourceSplits(source)),
                    "delete_file_bytes", Long.toString(deletes.fileSizeInBytes()),
                    "whole_file_requested_bytes", Long.toString(whole.sourceReadBytes(source)),
                    "range_requested_bytes", Long.toString(ranged.sourceReadBytes(source))));
            org.slf4j.LoggerFactory.getLogger(PhysicalTwoWorkerShuffleE2ETest.class).info(
                    "event=iceberg_position_delete_scan dataRows={} deletes={} deleteBytes={} rowGroups={} "
                            + "splits={} fullReadBytes={} rangeReadBytes={}",
                    rowCount, positions.size(), deletes.fileSizeInBytes(), data.splitOffsets().size(),
                    ranged.sourceSplits(source), whole.sourceReadBytes(source), ranged.sourceReadBytes(source));
        } finally {
            sqlRunner.executeDdl("DROP TABLE " + source);
        }
    }

    private static BuildKeyRange buildKeyRange(long minimum, long maximum) {
        return BuildKeyRange.newBuilder().setMinimum(minimum).setMaximum(maximum).build();
    }

    private static List<TypedRow> executeSqlWithFailureDrain(String sql, Set<String> before) {
        return FailedPhysicalQueryDrain.execute(() -> sqlRunner.execute(sql), before,
                () -> queryManager.getStateMachines().keySet(),
                queryId -> Awaitility.await("failed Native execution drained").atMost(Duration.ofSeconds(30))
                        .ignoreExceptionsInstanceOf(IllegalStateException.class).until(() -> {
                            taskTracker.requireQueryExecutionDrained(queryId);
                            var state = queryManager.getStateMachines().get(queryId);
                            return state != null && state.physicalCleanupApplied();
                        }));
    }

    /**
     * Do not measure a two-Worker placement decision using a busy snapshot from a previous query.
     * Both actual owners must publish idle resource observations before the measured query starts.
     */
    private static void awaitFreshPhysicalWorkers() {
        Instant after = Instant.now();
        Awaitility.await("fresh idle physical Worker resource heartbeats")
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(100))
                .until(() -> {
                    if (secondWorker == null || !secondWorker.isAlive()) {
                        throw new IllegalStateException("Second Worker exited: " + workerLogTail());
                    }
                    publishInProcessWorkerResourceHeartbeat();
                    WorkerInfo first = workerManager.getWorker(WORKER_ID);
                    WorkerInfo second = workerManager.getWorker(SECOND_WORKER_ID);
                    return readyAndIdle(first) && readyAndIdle(second) && second.lastHeartbeat().isAfter(after);
                });
    }

    private static boolean readyAndIdle(WorkerInfo worker) {
        return worker != null && worker.healthState() == HealthState.ACTIVE
                && worker.inFlightTaskCount() == 0 && worker.availableMemoryBytes() >= MIN_TASK_MEMORY_BYTES;
    }

    private static DrainedQuery executeWithDrainedReports(String sql) {
        awaitFreshPhysicalWorkers();
        var capture = new AtomicReference<>(new ConcurrentHashMap<String, TaskReport>());
        taskTracker.addExecutionDrainListener(report -> {
            var reports = capture.get();
            if (reports != null && report.hasNativeTaskStats()) {
                reports.put(report.getAttempt().getTaskId(), report);
            }
        });
        var before = new HashSet<>(queryManager.getStateMachines().keySet());
        long started = System.nanoTime();
        try {
            var rows = executeSqlWithFailureDrain(sql, before);
            long completed = System.nanoTime() - started;
            var issued = new HashSet<>(queryManager.getStateMachines().keySet());
            issued.removeAll(before);
            assertThat(issued).hasSize(1);
            String queryId = issued.iterator().next();
            Awaitility.await("Native execution drained").atMost(Duration.ofSeconds(30))
                    .ignoreExceptionsInstanceOf(IllegalStateException.class).untilAsserted(() -> {
                        taskTracker.requireQueryExecutionDrained(queryId);
                        assertThat(queryManager.getStateMachines().get(queryId).physicalCleanupApplied()).isTrue();
                        assertThat(queryProfileService().getProfile(queryId, E2E_USER_PRINCIPAL)).isPresent();
                    });
            var profile = queryProfileService().getProfile(queryId, E2E_USER_PRINCIPAL).orElseThrow();
            var reports = capture.get().values().stream()
                    .filter(report -> report.getAttempt().getQueryOrJobId().equals(queryId)).toList();
            return new DrainedQuery(rows, reports, profile.executionGraph().runtimeFilterWaits(), profile.attempts(),
                    executionTiming(reports, completed));
        } finally {
            capture.set(null);
        }
    }

    private record DrainedQuery(List<TypedRow> rows, List<TaskReport> reports,
            List<RuntimeFilterWait> runtimeFilterWaits, List<Attempt> attempts, ExecutionTiming timing) {
        RuntimeFilterWait onlyRuntimeFilterWait() {
            assertThat(runtimeFilterWaits).hasSize(1);
            return runtimeFilterWaits.get(0);
        }

        List<BuildKeySummary> buildSummaries() {
            return reports.stream().map(TaskReport::getNativeTaskStats)
                    .flatMap(stats -> stats.getBuildKeySummariesList().stream()).toList();
        }

        long sourceSplits(String source) {
            return reports.stream().flatMap(report -> report.getCoverage().getSourceSnapshotsList().stream())
                    .filter(coverage -> coverage.getSourceId().equals(source))
                    .mapToLong(org.pangrova.protocol.v2.SourceSnapshotReport::getCompletedWorkUnits).sum();
        }

        long scanOutputBytes() {
            return reports.stream().flatMap(report -> report.getNativeTaskStats().getOperatorStatsList().stream())
                    .filter(stat -> stat.getOperatorType().equals("TableScan"))
                    .mapToLong(OperatorStats::getOutputBytes).sum();
        }

        List<TaskReport> sourceReports(String source) {
            return reports.stream().filter(report -> report.getCoverage().getSourceSnapshotsList().stream()
                    .anyMatch(coverage -> coverage.getSourceId().equals(source))).toList();
        }

        long sourceReadBytes(String source) {
            return sourceReports(source).stream().mapToLong(report -> report.getUsage().getObjectStoreReadBytes()).sum();
        }
    }

    private static ScanAggregates executeWithScanAggregates(String sql) {
        return executeWithScanAggregates(sql, true);
    }

    private static ScanAggregates executeWithScanAggregates(String sql, boolean reduce) {
        return executeWithScanAggregates(sql, reduce ? "Aggregation" : null);
    }

    private static ScanAggregates executeWithScanAggregates(String sql, String reductionOperator) {
        awaitFreshPhysicalWorkers();
        var capture = new AtomicReference<>(new ConcurrentHashMap<String, TaskReport>());
        taskTracker.addExecutionDrainListener(report -> {
            var reports = capture.get();
            if (reports != null && report.hasNativeTaskStats()) {
                reports.put(report.getAttempt().getTaskId(), report);
            }
        });
        var before = new HashSet<>(queryManager.getStateMachines().keySet());
        long started = System.nanoTime();
        try {
            var rows = executeSqlWithFailureDrain(sql, before);
            long completed = System.nanoTime() - started;
            var issued = new HashSet<>(queryManager.getStateMachines().keySet());
            issued.removeAll(before);
            assertThat(issued).hasSize(1);
            String queryId = issued.iterator().next();
            var aggregateResult = new AtomicReference<ScanAggregates>();
            Awaitility.await("Native scan and aggregation receipts").atMost(Duration.ofSeconds(30))
                    .ignoreExceptionsInstanceOf(IllegalStateException.class)
                    .untilAsserted(() -> {
                        taskTracker.requireQueryExecutionDrained(queryId);
                        var reports = capture.get().values().stream()
                                .filter(report -> report.getAttempt().getQueryOrJobId().equals(queryId)).toList();
                        var scanWorkers = reports.stream()
                                .filter(report -> report.getNativeTaskStats().getOperatorStatsList().stream()
                                        .anyMatch(stat -> stat.getOperatorType().equals("TableScan")))
                                .toList();
                        assertThat(scanWorkers).extracting(report -> report.getAttempt().getWorkerExecutionIdentity())
                                .contains(workerManager.getWorker(WORKER_ID).workerExecutionIdentity().toProto(),
                                        workerManager.getWorker(SECOND_WORKER_ID).workerExecutionIdentity().toProto());
                        var scanStats = scanWorkers.stream().flatMap(report ->
                                report.getNativeTaskStats().getOperatorStatsList().stream()).toList();
                        long scannedRows = scanStats.stream().filter(stat -> stat.getOperatorType().equals("TableScan"))
                                .mapToLong(OperatorStats::getOutputRows).sum();
                        var localReductions = scanStats.stream()
                                .filter(stat -> reductionOperator == null
                                        ? stat.getOperatorType().equals("Aggregation")
                                                || stat.getOperatorType().equals("PartialAggregation")
                                        : stat.getOperatorType().equals(reductionOperator))
                                .toList();
                        assertThat(localReductions).hasSize(reductionOperator == null ? 0 : scanWorkers.size());
                        long exchangeRows = scanStats.stream().filter(stat -> stat.getOperatorType().equals(
                                "CallbackSink")).mapToLong(OperatorStats::getInputRows).sum();
                        long exchangeBytes = scanWorkers.stream()
                                .mapToLong(report -> report.getNativeTaskStats().getShufflePayloadBytes()).sum();
                        aggregateResult.set(new ScanAggregates(
                                rows, scannedRows, localReductions, exchangeRows, exchangeBytes,
                                executionTiming(reports, completed)));
                    });
            return aggregateResult.get();
        } finally {
            capture.set(null);
        }
    }

    private record ScanAggregates(
            List<TypedRow> rows, long scannedRows, List<OperatorStats> localAggregates,
            long exchangeRows, long exchangeBytes, ExecutionTiming timing) {}

    private static ExecutionTiming executionTiming(List<TaskReport> reports, long clientCompletionNanos) {
        long cpu = 0;
        long projectCpu = 0;
        long projects = 0;
        for (var task : reports) {
            for (var operator : task.getNativeTaskStats().getOperatorStatsList()) {
                cpu += operator.getCpuNanos();
                if ("Project".equals(operator.getOperatorType()) || "FilterProject".equals(operator.getOperatorType())) {
                    projects++;
                    projectCpu += operator.getCpuNanos();
                }
            }
        }
        var delivery = reports.stream().filter(TaskReport::hasNativeResultDelivery).findFirst()
                .map(TaskReport::getNativeResultDelivery).orElse(null);
        return new ExecutionTiming(cpu, projectCpu, projects, clientCompletionNanos,
                delivery != null && delivery.hasFirstPayloadNanos() ? delivery.getFirstPayloadNanos() : null,
                delivery == null ? null : delivery.getTransportCompleteNanos());
    }

    private record ExecutionTiming(long operatorCpuNanos, long projectCpuNanos, long projects,
            long clientCompletionNanos, Long flightFirstPayloadNanos, Long flightCompleteNanos) {}

    private void requireDistributedResultAndDrain(Map<String, Set<WorkerExecutionIdentity>> drainedWorkers,
            Set<WorkerExecutionIdentity> expected) {
        Set<String> before = queryManager.getStateMachines().keySet();
        String sql = "SELECT o.id, MAX(o.score) AS score, c.label, r.region FROM "
                        + orders + " o JOIN " + customers + " c ON o.id = c.id "
                        + "JOIN " + regions + " r ON o.id = r.id "
                        + "GROUP BY o.id, c.label, r.region "
                        + "ORDER BY score DESC LIMIT 10";
        List<TypedRow> rows;
        try {
            rows = sqlRunner.execute(sql);
        } catch (RuntimeException failure) {
            StringBuilder tasks = new StringBuilder();
            Set<String> failedQueries = new HashSet<>(queryManager.getStateMachines().keySet());
            failedQueries.removeAll(before);
            for (String queryId : failedQueries) {
                tasks.append("query=").append(queryId).append(" stages=")
                        .append(queryManager.getStateMachines().get(queryId).getStageStates());
                for (String taskId : taskTracker.getTaskIds(queryId)) {
                    tasks.append(" task=").append(taskId)
                            .append(" worker=").append(taskTracker.getWorkerForTask(taskId))
                            .append(" state=").append(taskTracker.getTaskState(queryId, taskId));
                }
            }
            throw new AssertionError("Physical Worker query failed; second Worker log tail:\n"
                    + workerLogTail() + "\nCoordinator task snapshot: " + tasks, failure);
        }
        assertThat(rows).hasSize(10);
        for (int index = 0; index < 10; index++) {
            assertThat(rows.get(index).getLong("id")).isEqualTo(79L - index);
            assertThat(rows.get(index).getLong("score")).isEqualTo(79L - index);
            assertThat(rows.get(index).getString("region"))
                    .isEqualTo("region-" + ((79 - index) % 4));
        }
        assertThat(secondWorker.isAlive())
                .as("second physical Worker must remain alive through the query")
                .isTrue();

        Set<String> newQueries = new HashSet<>(queryManager.getStateMachines().keySet());
        newQueries.removeAll(before);
        assertThat(newQueries).hasSize(1);
        String queryId = newQueries.iterator().next();
        assertThat(queryManager.getStateMachines().get(queryId).getStageStates())
                .as("public SQL must plan multiple distributed stages")
                .hasSizeGreaterThanOrEqualTo(2);
        Awaitility.await("both physical Workers release every issued task")
                .atMost(Duration.ofSeconds(90))
                .pollInterval(Duration.ofMillis(100))
                .ignoreExceptionsInstanceOf(IllegalStateException.class)
                .untilAsserted(() -> {
                    taskTracker.requireQueryExecutionDrained(queryId);
                    assertThat(drainedWorkers.getOrDefault(queryId, Set.of())).containsAll(expected);
                    assertThat(queryManager.getStateMachines().get(queryId).physicalCleanupApplied()).isTrue();
                    var profile = queryProfileService().getProfile(queryId, E2E_USER_PRINCIPAL);
                    assertThat(profile).isPresent();
                    var graph = profile.orElseThrow().executionGraph();
                    assertThat(graph).isNotNull();
                    assertThat(graph.exchanges()).isNotEmpty().allSatisfy(edge -> {
                        assertThat(graph.stages()).extracting(stage -> stage.stageId())
                                .contains(edge.producerStageId(), edge.consumerStageId());
                        assertThat(edge.plannedPartitions()).isPositive();
                    });
                    assertThat(graph.transitions().stream().filter(event -> "FINISHED".equals(event.state())))
                            .extracting(event -> event.stageId())
                            .containsExactlyInAnyOrderElementsOf(graph.stages().stream()
                                    .map(stage -> stage.stageId()).toList());
                    assertThat(graph.transitions()).allSatisfy(event -> {
                        assertThat(event.elapsedNanos()).isNotNegative();
                        assertThat(event.generation()).isNotNegative();
                    });
                    assertThat(graph.downstreamPreparations()).isNotEmpty().allSatisfy(preparation -> {
                        assertThat(preparation.startedNanos()).isGreaterThanOrEqualTo(preparation.submittedNanos());
                        assertThat(preparation.finishedNanos()).isGreaterThanOrEqualTo(preparation.startedNanos());
                    });
                    assertThat(graph.downstreamPreparations()).anySatisfy(preparation ->
                            assertThat(preparation.outcome()).isEqualTo(
                                    org.pangrova.query.profiling.enums.PreparationOutcome.COMPLETED));
                    assertDispatchWork(graph);
                    var attempts = profile.orElseThrow().attempts();
                    assertThat(graph.selectedAttempts()).isNotEmpty().allSatisfy(selection ->
                            assertThat(attempts).anySatisfy(attempt -> {
                                assertThat(attempt.stageId()).isEqualTo(selection.stageId());
                                assertThat(attempt.partitionId()).isEqualTo(selection.partitionId());
                                assertThat(attempt.planEpoch()).isEqualTo(selection.planEpoch());
                                assertThat(attempt.attemptId()).isEqualTo(selection.attemptId());
                                assertThat(attempt.taskId()).isEqualTo(selection.taskId());
                            }));
                    assertThat(attempts.stream().mapToInt(attempt -> attempt.stageId()).distinct().count())
                            .isGreaterThanOrEqualTo(2);
                    assertThat(attempts).extracting(attempt -> attempt.workerId())
                            .contains(WORKER_ID, SECOND_WORKER_ID);
                    var timings = new java.util.TreeMap<String, String>();
                    for (var interval : graph.stageDispatchWork()) {
                        String key = "stage." + interval.stageId() + "." + interval.phase();
                        timings.put(key + ".nanos", Long.toString(interval.finishedNanos() - interval.startedNanos()));
                        if (interval.itemCount() != null) {
                            timings.put(key + ".items", Integer.toString(interval.itemCount()));
                        }
                    }
                    org.slf4j.LoggerFactory.getLogger(PhysicalTwoWorkerShuffleE2ETest.class).info(
                            "event=stage_dispatch_work timings={}", timings);
                });
    }

    private static void assertDispatchWork(org.pangrova.query.profiling.OperatorStatsSource.ExecutionGraph graph) {
        var work = graph.stageDispatchWork();
        assertThat(work).isNotEmpty().allSatisfy(interval -> {
            assertThat(interval.startedNanos()).isNotNegative();
            assertThat(interval.finishedNanos()).isGreaterThanOrEqualTo(interval.startedNanos());
            assertThat(interval.successful()).isTrue();
        });
        for (var stage : graph.stages()) {
            var intervals = work.stream().filter(interval -> interval.stageId() == stage.stageId()).toList();
            assertThat(intervals).extracting(interval -> interval.phase().name()).containsExactly(
                    "SERIALIZE_PLAN", "ENUMERATE_SPLITS", "VALIDATE_AND_BIND_PLAN", "SUBMIT_TASKS",
                    "OBSERVE_COHORT_ACK");
            for (int index = 1; index < intervals.size(); index++) {
                assertThat(intervals.get(index).startedNanos()).isGreaterThanOrEqualTo(
                        intervals.get(index - 1).finishedNanos());
                assertThat(intervals.get(index).generation()).isEqualTo(intervals.get(0).generation());
            }
            assertThat(intervals.get(3).itemCount()).isPositive();
            assertThat(intervals.get(4).itemCount()).isEqualTo(intervals.get(3).itemCount());
            var running = graph.transitions().stream().filter(transition ->
                    transition.stageId() == stage.stageId() && "RUNNING".equals(transition.state()))
                    .findFirst().orElseThrow();
            assertThat(intervals.get(4).finishedNanos()).isLessThanOrEqualTo(running.elapsedNanos());
        }
        assertThat(work).anySatisfy(interval -> {
            assertThat(interval.phase().name()).isEqualTo("ENUMERATE_SPLITS");
            assertThat(interval.itemCount()).isPositive();
        });
    }

    private static void seedTablesBeforeSecondWorkerJoins() {
        sqlRunner.executeDdl("CREATE TABLE " + orders + " (id BIGINT, score BIGINT)");
        sqlRunner.executeDdl("CREATE TABLE " + customers + " (id BIGINT, label VARCHAR)");
        sqlRunner.executeDdl("CREATE TABLE " + regions + " (id BIGINT, region VARCHAR)");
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
            sqlRunner.execute(ordersInsert.toString());
            sqlRunner.execute(customersInsert.toString());
            sqlRunner.execute(regionsInsert.toString());
        }
    }

    private static void seedDecimalTable() {
        sqlRunner.executeDdl("CREATE TABLE " + decimalOrders + " (score BIGINT)");
        for (int first = 0; first < 800; first += 100) {
            var rows = new StringJoiner(",");
            for (int score = first; score < first + 100; score++) {
                rows.add("(" + score + ")");
            }
            sqlRunner.execute("INSERT INTO " + decimalOrders + " VALUES " + rows);
        }
    }

    private static String workerLogTail() {
        try {
            String contents = Files.readString(workerLog);
            return contents.substring(Math.max(0, contents.length() - 20000));
        } catch (IOException failure) {
            return failure.toString();
        }
    }

}
