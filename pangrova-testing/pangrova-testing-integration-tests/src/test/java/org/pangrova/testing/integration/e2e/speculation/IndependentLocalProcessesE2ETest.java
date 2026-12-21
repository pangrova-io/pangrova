package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.common.client.enums.CancelOutcome;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.SqlSessionOpenRequest;
import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
    void writeQualityGateOnlyEvaluatesRulesFromTheCommitTenant() throws Exception {
        String name = "quality_tenant_" + UUID.randomUUID().toString().replace("-", "");
        String tableName = "spec_catalog.default." + name;
        try {
            processes.command("CREATE TABLE " + tableName + " (id BIGINT)", ResultProtocol.GRPC_TLS);
            processes.command("INSERT INTO " + tableName + " VALUES (1)", ResultProtocol.GRPC_TLS);
            long localId;
            UUID tableId;
            try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                    var rule = sql.executeQuery("CREATE DATA QUALITY RULE positive ON " + tableName
                            + " CHECK (id > 0) SEVERITY ERROR")) {
                assertThat(rule.next()).isTrue();
                localId = rule.getLong("rule_id");
                tableId = UUID.fromString(rule.getString("table_id"));
                assertThat(rule.next()).isFalse();
            }

            // Persist a sibling rule on the same stable table. Its subject has no membership
            // in this deployment, so dispatching it would reject an otherwise valid write.
            var storage = new org.pangrova.persistence.governance.postgresql.JdbcQualityRuleStore(
                    processes.metadataDataSource());
            var local = storage.getRule(localId).orElseThrow();
            assertThat(local.executionIdentity().tenantId()).isEqualTo(ProcessSecurityAuthority.TENANT);
            long foreignId = java.util.concurrent.ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
            var now = java.time.Instant.now();
            storage.createRule(new org.pangrova.governance.api.quality.DataQualityRule(foreignId,
                    "foreign_only", local.catalogName(), local.schemaName(), local.tableName(), "id > 100",
                    local.severity(), "private", true, null, now, now,
                    new org.pangrova.governance.api.quality.QualityExecutionIdentity(
                            local.executionIdentity().principal(), "unrelated-tenant"), tableId));
            assertThat(storage.getRules(tableId)).extracting(org.pangrova.governance.api.quality.DataQualityRule::ruleId)
                    .containsExactlyInAnyOrder(localId, foreignId);
            var write = processes.command("INSERT INTO " + tableName + " VALUES (2)", ResultProtocol.GRPC_TLS);
            try (var connection = processes.metadataDataSource().getConnection();
                    var query = connection.prepareStatement(
                            "SELECT rule_id, passed FROM quality_check_results WHERE table_id=?")) {
                query.setObject(1, tableId);
                try (var results = query.executeQuery()) {
                    assertThat(results.next()).isTrue();
                    assertThat(results.getLong("rule_id")).isEqualTo(localId);
                    assertThat(results.getBoolean("passed")).isTrue();
                    assertThat(results.next()).isFalse();
                }
            }
            try (var catalog = ProcessInputSnapshot.openCatalog(processes.warehouse(), processes.hostJdbcUrl())) {
                var table = catalog.loadTable(org.apache.iceberg.catalog.TableIdentifier.of("default", name));
                var snapshot = table.currentSnapshot();
                try (var rows = org.apache.iceberg.data.IcebergGenerics.read(table)
                        .useSnapshot(snapshot.snapshotId()).build()) {
                    assertThat(rows).extracting(row -> row.get(0, Long.class)).containsExactlyInAnyOrder(1L, 2L);
                }
                try (var input = table.io().newInputFile(snapshot.manifestListLocation()).newStream()) {
                    org.slf4j.LoggerFactory.getLogger(IndependentLocalProcessesE2ETest.class).info(
                            "event=quality_commit_tenant_verified queryId={} ruleId={} foreignId={} tableId={} "
                                    + "snapshot={} manifestSha256={}",
                            write.queryId(), localId, foreignId, tableId, snapshot.snapshotId(),
                            org.pangrova.common.crypto.Sha256Digests.sha256Hex(input.readAllBytes()));
                }
            }
        } catch (Exception | Error failure) {
            failure.addSuppressed(new IllegalStateException("Quality diagnostics: " + processes.retainDiagnostics()));
            throw failure;
        }
    }

    @Test
    void qualitySqlDoesNotFollowAReusedTableName() throws Exception {
        String name = "quality_reuse_" + UUID.randomUUID().toString().replace("-", "");
        String table = "spec_catalog.default." + name;
        String create = "CREATE TABLE " + table + " (id BIGINT)";
        String define = "CREATE DATA QUALITY RULE positive ON " + table + " CHECK (id > 0) SEVERITY ERROR";
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            processes.command(create, ResultProtocol.GRPC_TLS);
            String previousTable;
            long previousRule;
            try (var rule = sql.executeQuery(define)) {
                assertThat(rule.next()).isTrue();
                previousTable = rule.getString("table_id");
                previousRule = rule.getLong("rule_id");
            }
            processes.command("DROP TABLE " + table, ResultProtocol.GRPC_TLS);
            processes.command(create, ResultProtocol.GRPC_TLS);
            processes.command("INSERT INTO " + table + " VALUES (7),(-2)", ResultProtocol.GRPC_TLS);
            for (String command : List.of("SHOW DATA QUALITY RULES ON ", "RUN DATA QUALITY CHECK ON ")) {
                try (var rows = sql.executeQuery(command + table)) {
                    assertThat(rows.next()).as(command + table).isFalse();
                }
            }

            String currentTable;
            long currentRule;
            try (var rule = sql.executeQuery(define)) {
                assertThat(rule.next()).isTrue();
                currentTable = rule.getString("table_id");
                currentRule = rule.getLong("rule_id");
                assertThat(currentTable).isNotEqualTo(previousTable);
                assertThat(currentRule).isNotEqualTo(previousRule);
            }
            try (var catalog = ProcessInputSnapshot.openCatalog(processes.warehouse(), processes.hostJdbcUrl())) {
                var source = catalog.loadTable(org.apache.iceberg.catalog.TableIdentifier.of("default", name));
                var snapshot = source.currentSnapshot();
                List<Long> ids = new ArrayList<>();
                try (var rows = org.apache.iceberg.data.IcebergGenerics.read(source)
                        .useSnapshot(snapshot.snapshotId()).build()) {
                    for (var row : rows) ids.add(row.get(0, Long.class));
                }
                assertThat(ids).containsExactlyInAnyOrder(7L, -2L);
                var queryId = verifyQualityClient(sql, table, currentRule, currentTable, ids.size(),
                        ids.stream().filter(id -> id <= 0).count());
                try (var input = source.io().newInputFile(snapshot.manifestListLocation()).newStream()) {
                    org.slf4j.LoggerFactory.getLogger(IndependentLocalProcessesE2ETest.class).info(
                            "event=quality_reused_name_verified queryId={} previousTable={} tableId={} "
                                    + "previousRule={} ruleId={} snapshot={} manifestSha256={}",
                            queryId, previousTable, currentTable, previousRule, currentRule, snapshot.snapshotId(),
                            org.pangrova.common.crypto.Sha256Digests.sha256Hex(input.readAllBytes()));
                }
            }
        } catch (Exception | Error failure) {
            failure.addSuppressed(new IllegalStateException("Quality diagnostics: " + processes.retainDiagnostics()));
            throw failure;
        }
    }

    @Test
    void sampleReadKeepsTheCountSnapshotAcrossAConcurrentAppend() throws Exception {
        String name = "quality_pinned_" + UUID.randomUUID().toString().replace("-", "");
        String table = "spec_catalog.default." + name;
        processes.command("CREATE TABLE " + table + " (id BIGINT)", ResultProtocol.GRPC_TLS);
        processes.command("INSERT INTO " + table + " VALUES (7),(-1)", ResultProtocol.GRPC_TLS);
        try (var catalog = ProcessInputSnapshot.openCatalog(processes.warehouse(), processes.hostJdbcUrl());
                var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            var source = catalog.loadTable(org.apache.iceberg.catalog.TableIdentifier.of("default", name));
            var before = source.currentSnapshot();
            try (var rule = sql.executeQuery("CREATE DATA QUALITY RULE positive ON " + table
                    + " CHECK (id > 0) SEVERITY WARNING")) {
                assertThat(rule.next()).isTrue();
            }
            String read = interleaveQualityRead(table);
            source.refresh();
            var after = source.currentSnapshot();
            assertThat(after.snapshotId()).isNotEqualTo(before.snapshotId());
            for (var version : List.of(before, after)) {
                try (var rows = org.apache.iceberg.data.IcebergGenerics.read(source)
                        .useSnapshot(version.snapshotId()).build()) {
                    var ids = new ArrayList<Long>();
                    for (var row : rows) ids.add(row.get(0, Long.class));
                    if (version.snapshotId() == before.snapshotId()) {
                        assertThat(ids).containsExactlyInAnyOrder(7L, -1L);
                    } else {
                        assertThat(ids).containsExactlyInAnyOrder(7L, -1L, -2L);
                    }
                }
                try (var input = source.io().newInputFile(version.manifestListLocation()).newStream()) {
                    org.slf4j.LoggerFactory.getLogger(IndependentLocalProcessesE2ETest.class).info(
                            "event=quality_snapshot_verified queryId={} snapshot={} manifestSha256={} counted={}",
                            read, version.snapshotId(),
                            org.pangrova.common.crypto.Sha256Digests.sha256Hex(input.readAllBytes()),
                            version.snapshotId() == before.snapshotId());
                }
            }
        } catch (Exception | Error failure) {
            failure.addSuppressed(new IllegalStateException("Quality diagnostics: " + processes.retainDiagnostics()));
            throw failure;
        }
    }

    private static String interleaveQualityRead(String table) throws Exception {
        // Pause only the second child grant, after the count has drained but before samples are planned.
        try (var connection = processes.metadataDataSource().getConnection();
                var gate = connection.createStatement()) {
            gate.execute("""
                    CREATE SEQUENCE quality_read_ordinal;
                    CREATE FUNCTION pause_quality_samples() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        IF nextval('quality_read_ordinal') = 2 THEN
                            PERFORM pg_advisory_xact_lock(hashtext(current_schema()), 735);
                        END IF;
                        RETURN NEW;
                    END;
                    $$;
                    CREATE TRIGGER pause_quality_samples AFTER INSERT ON execution_anchor
                    FOR EACH ROW WHEN (NEW.quality_parent_id IS NOT NULL) EXECUTE FUNCTION pause_quality_samples();
                    SELECT pg_advisory_lock(hashtext(current_schema()), 735)
                    """);
            var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                var check = executor.submit(() -> runPinnedQualityRead(table));
                try {
                    Awaitility.await().atMost(Duration.ofSeconds(20)).until(() -> {
                        if (check.isDone()) {
                            throw new AssertionError("Quality read finished before the sample barrier: " + check.get());
                        }
                        try (var blocked = gate.executeQuery("SELECT EXISTS (SELECT FROM pg_stat_activity "
                                + "WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid)))")) {
                            return blocked.next() && blocked.getBoolean(1);
                        }
                    });
                    processes.command("INSERT INTO " + table + " VALUES (-2)", ResultProtocol.GRPC_TLS);
                } finally {
                    gate.execute("SELECT pg_advisory_unlock(hashtext(current_schema()), 735)");
                }
                return check.get(30, java.util.concurrent.TimeUnit.SECONDS);
            } finally {
                executor.shutdownNow();
                gate.execute("DROP TRIGGER pause_quality_samples ON execution_anchor; "
                        + "DROP FUNCTION pause_quality_samples(); DROP SEQUENCE quality_read_ordinal");
            }
        }
    }

    private static String runPinnedQualityRead(String table) throws Exception {
        try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                var results = sql.executeQuery("RUN DATA QUALITY CHECK ON " + table)) {
            assertThat(results.next()).isTrue();
            assertThat(results.getLong("total_rows")).isEqualTo(2);
            assertThat(results.getLong("failed_rows")).isOne();
            assertThat(results.getString("error_message")).contains("Sample violations: 1 rows");
            assertThat(results.next()).isFalse();
            return sql.unwrap(org.pangrova.client.jdbc.PangrovaStatement.class)
                    .lastAcceptedSubmission().orElseThrow().queryId();
        }
    }

    @Test
    void qualitySqlUsesIndependentNativeWorkersAndReopensRulesAgainstTheSdkOracle() throws Exception {
        String name = "quality_rows_" + UUID.randomUUID().toString().replace("-", "");
        String tableName = "spec_catalog.default." + name;
        try {
            processes.command("CREATE TABLE " + tableName + " (id BIGINT, amount BIGINT)", ResultProtocol.GRPC_TLS);
            processes.command("INSERT INTO " + tableName + " VALUES (1,1),(2,2),(3,3),(4,-1),(5,NULL)",
                    ResultProtocol.GRPC_TLS);
            long snapshotId;
            String snapshotDigest;
            long total = 0;
            long failed = 0;
            try (var catalog = ProcessInputSnapshot.openCatalog(processes.warehouse(), processes.hostJdbcUrl())) {
                var table = catalog.loadTable(org.apache.iceberg.catalog.TableIdentifier.of("default", name));
                var snapshot = table.currentSnapshot();
                snapshotId = snapshot.snapshotId();
                try (var input = table.io().newInputFile(snapshot.manifestListLocation()).newStream()) {
                    snapshotDigest = java.util.HexFormat.of().formatHex(
                            java.security.MessageDigest.getInstance("SHA-256").digest(input.readAllBytes()));
                }
                try (var rows = org.apache.iceberg.data.IcebergGenerics.read(table).useSnapshot(snapshotId).build()) {
                    for (var row : rows) {
                        Long amount = row.get(1, Long.class);
                        total++;
                        if (amount == null || amount <= 0) failed++;
                    }
                }
            }
            assertThat(total).isEqualTo(5);
            assertThat(failed).isEqualTo(2);
            long ruleId;
            String tableId;
            String firstQuery;
            try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                try (var rule = sql.executeQuery("CREATE DATA QUALITY RULE positive ON " + tableName
                        + " CHECK (amount > 0) SEVERITY ERROR")) {
                    assertThat(rule.next()).isTrue();
                    ruleId = rule.getLong("rule_id");
                    tableId = rule.getString("table_id");
                    assertThat(ruleId).isPositive();
                    assertThat(UUID.fromString(tableId)).isNotNull();
                    assertThat(rule.next()).isFalse();
                }
                firstQuery = verifyQualityClient(sql, tableName, ruleId, tableId, total, failed);
                org.assertj.core.api.Assertions.assertThatThrownBy(() -> sql.executeQuery(
                        "CREATE DATA QUALITY RULE positive ON " + tableName
                                + " CHECK (amount > 100) SEVERITY WARNING"))
                        .isInstanceOf(java.sql.SQLException.class);
            }
            processes.restartQueryCoordinator();
            processes.restartWorker("local-worker-1");
            String resumedQuery;
            try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                resumedQuery = verifyQualityClient(sql, tableName, ruleId, tableId, total, failed);
            }
            assertThat(resumedQuery).isNotEqualTo(firstQuery);
            try (var catalog = ProcessInputSnapshot.openCatalog(processes.warehouse(), processes.hostJdbcUrl())) {
                var snapshot = catalog.loadTable(org.apache.iceberg.catalog.TableIdentifier.of("default", name))
                        .currentSnapshot();
                assertThat(snapshot.snapshotId()).isEqualTo(snapshotId);
                try (var input = catalog.loadTable(org.apache.iceberg.catalog.TableIdentifier.of("default", name))
                        .io().newInputFile(snapshot.manifestListLocation()).newStream()) {
                    assertThat(java.util.HexFormat.of().formatHex(
                            java.security.MessageDigest.getInstance("SHA-256").digest(input.readAllBytes())))
                            .isEqualTo(snapshotDigest);
                }
            }
            org.slf4j.LoggerFactory.getLogger(IndependentLocalProcessesE2ETest.class).info(
                    "event=quality_client_verified queryId={} resumedQueryId={} ruleId={} tableId={} "
                            + "snapshot={} manifestSha256={} totalRows={} failedRows={}",
                    firstQuery, resumedQuery, ruleId, tableId, snapshotId, snapshotDigest, total, failed);
        } catch (Exception | Error failure) {
            failure.addSuppressed(new IllegalStateException("Quality diagnostics: " + processes.retainDiagnostics()));
            throw failure;
        }
    }

    private static String verifyQualityClient(java.sql.Statement sql, String table,
            long ruleId, String tableId, long total, long failed) throws Exception {
        try (var rules = sql.executeQuery("SHOW DATA QUALITY RULES ON " + table)) {
            assertThat(rules.next()).isTrue();
            assertThat(rules.getLong("rule_id")).isEqualTo(ruleId);
            assertThat(rules.getString("table_id")).isEqualTo(tableId);
            assertThat(rules.getString("severity")).isEqualTo("ERROR");
            assertThat(rules.next()).isFalse();
        }
        try (var checked = sql.executeQuery("RUN DATA QUALITY CHECK ON " + table)) {
            assertThat(checked.next()).isTrue();
            assertThat(checked.getLong("rule_id")).isEqualTo(ruleId);
            assertThat(checked.getString("table_id")).isEqualTo(tableId);
            assertThat(checked.getBoolean("passed")).isFalse();
            assertThat(checked.getLong("total_rows")).isEqualTo(total);
            assertThat(checked.getLong("failed_rows")).isEqualTo(failed);
            assertThat(checked.next()).isFalse();
        }
        String queryId = sql.unwrap(org.pangrova.client.jdbc.PangrovaStatement.class)
                .lastAcceptedSubmission().orElseThrow().queryId();
        assertThat(processes.status(queryId).state()).isEqualTo("FINISHED");
        return queryId;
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
                assertThat(rows.isBeforeFirst()).isTrue();
                assertThat(rows.next()).isTrue();
                assertThat(rows.isFirst()).isTrue();
                assertThat(rows.isLast()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(45L);
                assertThat(rows.next()).isFalse();
                assertThat(rows.isAfterLast()).isTrue();
            }
            var submitted = statement.unwrap(org.pangrova.client.jdbc.PangrovaPreparedStatement.class)
                    .lastAcceptedSubmission().orElseThrow();
            ClientTaskProfiles.verify(processes, http, jdbc, submitted.queryId());
            statement.setInt(2, -1);
            try (var empty = statement.executeQuery()) {
                assertThat(empty.isBeforeFirst()).isFalse();
                assertThat(empty.isLast()).isFalse();
                assertThat(empty.next()).isFalse();
                assertThat(empty.isAfterLast()).isFalse();
            }
            statement.setInt(2, 42);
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
        assertThat(IndependentLocalProcesses.outputRows(cli.output())).containsExactly(List.of("45"));
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python != null) processes.verifyInstalledSqlBinding(java.nio.file.Path.of(python), sql, parameters, 45);
        org.slf4j.LoggerFactory.getLogger(IndependentLocalProcessesE2ETest.class)
                .info("Bound score HTTP={} CLI={} table={} expected=45", queryId, cli.queryId(), orders);
    }

    @Test
    void packagedCliConsumesItsOriginalBoundQueryThroughMutualTls(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        var sql = java.nio.file.Files.writeString(directory.resolve("bound.sql"),
                "SELECT score-? AS adjusted FROM " + orders + " WHERE id=?");
        var parameters = java.nio.file.Files.writeString(directory.resolve("parameters.json"), "[-3,42]");
        var receipt = directory.resolve("query.json");
        var output = directory.resolve("bound.arrow");
        var submitted = processes.cliReceipt(List.of("--query-job-action", "submit",
                "--query-job-receipt", receipt.toString(), "--file", sql.toString(),
                "--parameters-file", parameters.toString()), false);
        String id = submitted.required("query_id").asText();
        var consumed = processes.cliReceipt(List.of("--query-job-action", "consume",
                "--query-job-receipt", receipt.toString(), "--query-job-output", output.toString(),
                "--query-job-timeout", "90s"), true);
        assertThat(consumed.required("query_id").asText()).isEqualTo(id);
        assertThat(consumed.required("state").asText()).isEqualTo("FINISHED");
        assertThat(consumed.required("drained").asBoolean()).isTrue();
        assertThat(consumed.required("result_rows").asLong()).isOne();
        assertThat(consumed.required("result_sha256").asText()).isEqualTo(
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(java.nio.file.Files.readAllBytes(output)));
        try (var allocator = new org.apache.arrow.memory.RootAllocator(8 << 20);
                var bytes = java.nio.file.Files.newInputStream(output);
                var ipc = new org.apache.arrow.vector.ipc.ArrowStreamReader(bytes, allocator)) {
            var scores = new ArrayList<Object>();
            while (ipc.loadNextBatch()) {
                var batch = ipc.getVectorSchemaRoot();
                assertThat(batch.getFieldVectors()).hasSize(1);
                for (int row = 0; row < batch.getRowCount(); row++) scores.add(batch.getVector(0).getObject(row));
            }
            assertThat(scores).containsExactly(45L);
        }
        assertThat(processes.status(id).drained()).isTrue();
    }

    @Test
    void durableSessionSharesOneRevisionAndTypedRowsAcrossClients(
            @org.junit.jupiter.api.io.TempDir Path directory) throws Exception {
        var defaults = Map.of("catalog", "spec_catalog", "schema", "default", "timezone", "UTC");
        String sql = "SELECT id, label, CAST(id AS DECIMAL(12, 2)) AS amount, CAST(NULL AS BIGINT) AS missing FROM "
                + customers.substring(customers.lastIndexOf('.') + 1) + " WHERE id=42";
        try (var http = processes.coordinatorClientBuilder().build(); var connection = processes.openJdbc()) {
            var jdbc = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class);
            var opened = http.openSqlSession(new SqlSessionOpenRequest(defaults, 600_000),
                    UUID.randomUUID().toString());
            UUID session = opened.sessionId();
            UUID mutation;
            SqlSessionRevisionResponse selected;
            try {
                assertThat(opened.revision()).isZero();
                assertThat(opened.properties()).isEqualTo(defaults);
                assertThat(jdbc.getSqlSession(session)).isEqualTo(opened);
                long deadline = System.currentTimeMillis() + 60_000;
                var set = http.beginSessionQuery("SET 'timezone' = 'Europe/Paris'", Map.of(),
                        opened.selection(), UUID.randomUUID().toString());
                mutation = UUID.fromString(set.submission().queryId());
                try (var rows = http.openResult(ProcessQueryResults.awaitResult(set, deadline), deadline)) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.value(0).toString()).isEqualTo(session.toString());
                    assertThat(rows.value(1)).isEqualTo(1L);
                    assertThat(rows.next()).isFalse();
                }
                assertThat(awaitPhysicalDrain(set, deadline).state()).isEqualTo("FINISHED");
                selected = jdbc.getSqlSessionReceipt(session, mutation);
                assertThat(selected.revision()).isOne();
                assertThat(selected.properties()).isEqualTo(Map.of(
                        "catalog", "spec_catalog", "schema", "default", "timezone", "Europe/Paris"));
                assertThat(http.getSqlSession(session)).isEqualTo(selected);
                assertThatThrownBy(() -> http.submitSessionQuery(sql, Map.of(), opened.selection(),
                        UUID.randomUUID().toString())).isInstanceOfSatisfying(PangrovaClientException.class,
                                failure -> assertThat(failure.errorCode()).isEqualTo("SESSION_REVISION_CONFLICT"));
                var read = http.beginSessionQuery(sql, Map.of(), selected.selection(), UUID.randomUUID().toString());
                deadline = System.currentTimeMillis() + 60_000;
                try (var rows = http.openResult(ProcessQueryResults.awaitResult(read, deadline), deadline)) {
                    assertThat(rows.next()).isTrue();
                    assertSessionValues(rows.value(0), rows.value(1), rows.value(2), rows.value(3));
                    assertThat(rows.next()).isFalse();
                }
                assertThat(awaitPhysicalDrain(read, deadline).state()).isEqualTo("FINISHED");
                try (var statement = connection.createStatement()) {
                    var bound = statement.unwrap(org.pangrova.client.jdbc.PangrovaStatement.class);
                    try (var rows = bound.executeSessionQuery(sql, selected.selection(), Map.of(),
                            UUID.randomUUID().toString())) {
                        assertThat(rows.next()).isTrue();
                        assertSessionValues(rows.getObject(1), rows.getString(2), rows.getBigDecimal(3),
                                rows.getObject(4));
                        assertThat(rows.wasNull()).isTrue();
                        assertThat(rows.next()).isFalse();
                    }
                    String cli = consumeSelectedSession(directory, selected, sql);
                    processes.verifyInstalledSqlSession(session, mutation, sql);
                    org.slf4j.LoggerFactory.getLogger(getClass()).info(
                            "SQL session={} revision=1 SET={} HTTP={} JDBC={} CLI={}", session, mutation,
                            read.submission().queryId(), bound.lastAcceptedSubmission().orElseThrow().queryId(), cli);
                }
                assertThat(http.getSqlSession(session)).isEqualTo(selected);
            } finally {
                jdbc.closeSqlSession(session);
            }
            assertThat(http.getSqlSessionReceipt(session, mutation)).isEqualTo(selected);
        }
    }

    private static void assertSessionValues(Object id, Object label, Object amount, Object missing) {
        assertThat(id).isEqualTo(42L);
        assertThat(label.toString()).isEqualTo("label-42");
        assertThat(amount).isEqualTo(new BigDecimal("42.00"));
        assertThat(missing).isNull();
    }

    private static String consumeSelectedSession(Path directory, SqlSessionRevisionResponse selected, String query)
            throws Exception {
        var sql = Files.writeString(directory.resolve("session.sql"), query);
        var receipt = directory.resolve("session.json");
        var output = directory.resolve("session.arrow");
        var submitted = processes.cliReceipt(List.of("--query-job-action", "submit", "--query-job-receipt",
                receipt.toString(), "--file", sql.toString(), "--sql-session-id", selected.sessionId().toString(),
                "--sql-session-revision", Long.toString(selected.revision()),
                "--idempotency-key", UUID.randomUUID().toString()), false);
        String id = submitted.required("query_id").asText();
        var consumed = processes.cliReceipt(List.of("--query-job-action", "consume", "--query-job-receipt",
                receipt.toString(), "--query-job-output", output.toString(), "--query-job-timeout", "90s"), true);
        assertThat(consumed.required("query_id").asText()).isEqualTo(id);
        assertThat(consumed.required("state").asText()).isEqualTo("FINISHED");
        assertThat(consumed.required("drained").asBoolean()).isTrue();
        assertThat(consumed.required("result_rows").asLong()).isOne();
        assertThat(consumed.required("result_sha256").asText()).isEqualTo(
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(Files.readAllBytes(output)));
        try (var allocator = new org.apache.arrow.memory.RootAllocator(8 << 20);
                var input = Files.newInputStream(output);
                var ipc = new org.apache.arrow.vector.ipc.ArrowStreamReader(input, allocator)) {
            int rows = 0;
            while (ipc.loadNextBatch()) {
                var batch = ipc.getVectorSchemaRoot();
                assertThat(batch.getFieldVectors()).hasSize(4);
                for (int i = 0; i < batch.getRowCount(); i++) {
                    assertSessionValues(batch.getVector(0).getObject(i), batch.getVector(1).getObject(i),
                            batch.getVector(2).getObject(i), batch.getVector(3).getObject(i));
                    rows++;
                }
            }
            assertThat(rows).isOne();
        }
        return id;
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
        ProcessQueryResults.assertBothWorkersFinishedAndDrained(processes, baseline.queryId());

        var unqualified = joinSql().replace("spec_catalog.default.", "");
        var scoped = processes.requireSuccessfulExecution(
                processes.executeSql(unqualified, ResultProtocol.GRPC_TLS, Duration.ofMinutes(5),
                        Map.of("catalog", "spec_catalog", "schema", "default")),
                ResultDisposition.STREAM, ResultProtocol.GRPC_TLS);
        assertExactRows(scoped.output());
        ProcessQueryResults.assertBothWorkersFinishedAndDrained(processes, scoped.queryId());
        org.slf4j.LoggerFactory.getLogger(IndependentLocalProcessesE2ETest.class)
                .info("CLI scoped join query={} baseline={} rows=10", scoped.queryId(), baseline.queryId());

        processes.stopAndRestartFirstWorker();
        assertThat(processes.coordinatorPid()).isEqualTo(coordinatorPid);
        assertThat(processes.pid("local-worker-1")).isNotEqualTo(firstPid);
        assertThat(processes.pid("local-worker-2")).isEqualTo(secondPid);
        var afterRestart = processes.query(joinSql(), ResultProtocol.GRPC_TLS);
        assertExactRows(afterRestart.output());
        ProcessQueryResults.assertBothWorkersFinishedAndDrained(processes, afterRestart.queryId());
        Awaitility.await("persisted tenant query owner release")
                .atMost(Duration.ofSeconds(60))
                .until(() -> processes.activeTenantReservations() == 0);
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private static void assertExactRows(String output) {
        var rows = IndependentLocalProcesses.outputRows(output);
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
