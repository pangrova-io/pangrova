package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.integration.e2e.ai.SharedAiProvider;
import org.pangrova.testing.integration.e2e.ai.GeneratedSqlPublicationAssertions;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Real model I/O from two isolated production Worker JVMs, including joined restart. */
@E2ETest
@Tag("ai-provider")
class IndependentAiProcessesE2ETest extends ContainerTestBase {

    @Test
    void bothNativeWorkersInvokeTheRealModelBeforeAndAfterWorkerRestart() throws Exception {
        try (var provider = new SharedAiProvider(); var storage = IndependentStageStorage.retainedMedia()) {
            var deployment = provider.prepare();
            try (var processes = new IndependentLocalProcesses(deployment)) {
                try {
                    processes.configureStageStorage(storage);
                    processes.enableOrdinaryWriteReceipts();
                    processes.startCoordinatorAndFirstWorker();
                    declareManagedModelSource(processes, storage);
                    String table = "spec_catalog.default.ai_process_"
                            + UUID.randomUUID().toString().replace("-", "");
                    processes.command("CREATE TABLE " + table + " (id BIGINT, prompt VARCHAR)",
                            ResultProtocol.GRPC_TLS);
                    for (int id = 0; id < 4; id++) {
                        processes.command("INSERT INTO " + table + " VALUES (" + id
                                + ", 'Reply with one word for greeting " + id + ".')", ResultProtocol.GRPC_TLS);
                    }
                    requireUsageDenied(processes, provider, table);
                    // The provider deployment permits inference. The SQL principal must independently
                    // acquire usage on this model, without embedding registration or management rights.
                    String model = "\"" + SharedAiProvider.LOGICAL_MODEL + "\"";
                    String grant = "USAGE_MODEL ON MODEL " + model;
                    assertThat(processes.modelGrants()).isEmpty();
                    processes.stagePrivilege("GRANT " + grant + " TO ROLE spec_process_operator");
                    assertThat(processes.modelGrants()).containsExactly(new ProcessMetaAuthority.ModelGrant(
                            SharedAiProvider.LOGICAL_MODEL, "USAGE_MODEL", false));
                    verifySingleWorkerModelCalls(processes, provider, table, "local-worker-1");
                    processes.startSecondWorker();
                    processes.enrollOrdinaryWorkers();
                    assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                            processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
                    verifyArithmetic(processes, table);
                    verifySelectedCallbacks(processes, provider, table);
                    executeAndVerify(processes, provider, table);
                    long previous = processes.pid("local-worker-1");
                    processes.stopAndRestartFirstWorker(() ->
                            verifySingleWorkerModelCalls(processes, provider, table, "local-worker-2"));
                    assertThat(processes.pid("local-worker-1")).isNotEqualTo(previous);
                    executeAndVerify(processes, provider, table);
                    processes.stagePrivilege("REVOKE " + grant + " FROM ROLE spec_process_operator CASCADE");
                    assertThat(processes.modelGrants()).isEmpty();
                    requireUsageDenied(processes, provider, table);
                    Awaitility.await("AI task owners released their tenant reservation")
                            .atMost(Duration.ofSeconds(60))
                            .until(() -> processes.activeTenantReservations() == 0);
                    assertThat(processes.reports().forwardingFailures()).isEmpty();
                } catch (Exception | Error failure) {
                    failure.addSuppressed(new IllegalStateException(
                            "AI process diagnostics retained at " + processes.retainDiagnostics()));
                    throw failure;
                }
            }
        }
    }

    @Test
    void generatedBatchesAreReusedAcrossSnapshotsOnIndependentWorkers() throws Exception {
        try (var provider = new SharedAiProvider(); var storage = IndependentStageStorage.retainedMedia();
                var processes = IndependentLocalProcesses.indexed(provider.prepare())) {
            try {
                startGeneratedTables(processes, provider, storage);
                String table = createGeneratedTable(processes);
                String qualified = "spec_catalog.default." + table;
                long before = provider.requestCount("/v1/embeddings");
                var first = appendAndAwaitPublication(processes, table, 1);
                assertThat(first.workerIncarnations()).hasSize(1);
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                long firstPid = processes.pid("local-worker-1");
                assertThat(Set.of(firstPid, processes.pid("local-worker-2"), processes.coordinatorPid(),
                        ProcessHandle.current().pid())).hasSize(4);
                var second = appendAndAwaitPublication(processes, table, 2);
                var third = appendAndAwaitPublication(processes, table, 3);
                assertThat(List.of(first.snapshot(), second.snapshot(), third.snapshot())).doesNotHaveDuplicates();
                assertThat(List.of(first.commitFingerprint(), second.commitFingerprint(), third.commitFingerprint()))
                        .doesNotHaveDuplicates();
                // Three uses of the original object on two Workers guarantee at least one local reuse.
                // A page assigned to a different Worker must pay for a cold miss.
                long calls = provider.requestCount("/v1/embeddings") - before;
                assertThat(calls).as("three commits, six source pages, no cross-process cache").isBetween(3L, 5L);
                processes.stopAndRestartFirstWorker(() -> {
                    var fourth = appendAndAwaitPublication(processes, table, 4);
                    assertThat(fourth.workerIncarnations()).hasSize(1)
                            .doesNotContainAnyElementsOf(first.workerIncarnations());
                    assertThat(fourth.snapshot()).isNotIn(first.snapshot(), second.snapshot(), third.snapshot());
                });
                assertThat(processes.pid("local-worker-1")).isNotEqualTo(firstPid);
                verifyGeneratedVectors(processes, provider, qualified);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Generated value diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    static void startGeneratedTables(IndependentLocalProcesses processes, SharedAiProvider provider, IndependentStageStorage storage)
            throws Exception {
        processes.configureStageStorage(storage);
        processes.enableOrdinaryWriteReceipts();
        processes.configureLocalMaterializedArtifactRoot();
        startGeneratedTablesWithConfiguredArtifactRoot(processes, provider, storage);
    }

    static void startGeneratedTablesWithConfiguredArtifactRoot(
            IndependentLocalProcesses processes, SharedAiProvider provider, IndependentStageStorage storage) throws Exception {
        startGeneratedModel(processes, provider);
        declareManagedModelSource(processes, storage);
    }

    private static void declareManagedModelSource(IndependentLocalProcesses processes, IndependentStageStorage storage)
            throws Exception {
        ManagedDatasetCatalogFixture.declare(processes, storage, "spec_catalog", storage.sourceBucket(), "warehouse");
        processes.enrollManagedDatasetSource(storage, "spec_catalog");
    }

    static void startGeneratedModel(IndependentLocalProcesses processes, SharedAiProvider provider) throws Exception {
        processes.allowModel(SharedAiProvider.EMBEDDING_LOGICAL_MODEL);
        processes.startCoordinatorAndFirstWorker();
        var created = processes.query("CREATE EMBEDDING MODEL \"" + SharedAiProvider.EMBEDDING_LOGICAL_MODEL
                + "\" (provider = 'openai-compatible', endpoint = '" + provider.endpoint("/v1/embeddings")
                + "', dimension = " + SharedAiProvider.EMBEDDING_DIMENSION + ", authentication = 'none', "
                + "query_prefix = '" + SharedAiProvider.QUERY_PREFIX + "', document_prefix = '"
                + SharedAiProvider.DOCUMENT_PREFIX + "', max_batch_size = 8, max_requests_per_second = 32)",
                ResultProtocol.GRPC_TLS);
        assertThat(created.output()).contains("Embedding model '" + SharedAiProvider.EMBEDDING_LOGICAL_MODEL
                + "' created");
    }

    private static String createGeneratedTable(IndependentLocalProcesses processes) throws Exception {
        String table = "generation_" + UUID.randomUUID().toString().replace("-", "");
        String qualified = "spec_catalog.default." + table;
        processes.command("CREATE TABLE " + qualified + " (id BIGINT, content VARCHAR, embedding VECTOR("
                + SharedAiProvider.EMBEDDING_DIMENSION + ") GENERATED ALWAYS AS (AI_EMBED('"
                + SharedAiProvider.EMBEDDING_LOGICAL_MODEL + "', content)) EMBEDDING MODE ASYNC)",
                ResultProtocol.GRPC_TLS);
        return table;
    }

    @Test
    void tenantCeilingEvictsColdGeneratedValuesWhileWorkerHasFreeSpace() throws Exception {
        try (var provider = new SharedAiProvider(); var storage = IndependentStageStorage.retainedMedia();
                var processes = IndependentLocalProcesses.indexed(provider.prepare())) {
            try {
                long ceiling = 2048;
                processes.limitTenantArtifactBytes(ceiling);
                startGeneratedTables(processes, provider, storage);
                var first = createGeneratedTable(processes);
                var second = createGeneratedTable(processes);
                var firstReceipt = appendAndAwaitPublication(processes, first, 1);
                var secondReceipt = appendAndAwaitPublication(processes, second, 1);
                assertThat(firstReceipt.totalBytes()).isLessThanOrEqualTo(ceiling);
                assertThat(secondReceipt.totalBytes()).isLessThanOrEqualTo(ceiling);
                assertThat(firstReceipt.totalBytes() + secondReceipt.totalBytes()).isGreaterThan(ceiling);
                long beforeReads = provider.requestCount("/v1/embeddings");
                verifyArtifactRead(processes, first, firstReceipt.totalBytes(), false, false);
                verifyArtifactRead(processes, first, firstReceipt.totalBytes(), true, false);
                verifyArtifactRead(processes, second, secondReceipt.totalBytes(), false, true);
                verifyArtifactRead(processes, first, firstReceipt.totalBytes(), false, true);
                assertThat(provider.requestCount("/v1/embeddings")).isEqualTo(beforeReads);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Cache diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyArtifactRead(IndependentLocalProcesses processes, String table, long bytes,
            boolean warm, boolean eviction) throws Exception {
        var result = processes.query("SELECT id FROM spec_catalog.default." + table
                + " WHERE embedding IS NOT NULL", ResultProtocol.GRPC_TLS);
        assertThat(rows(result.output())).containsExactly(List.of("1"));
        Awaitility.await("Native cache use for " + result.queryId()).atMost(Duration.ofSeconds(15))
                .untilAsserted(() -> {
                    var observations = new java.util.ArrayList<org.pangrova.protocol.v2.NativeTaskStats>();
                    for (var delivery : processes.reports().deliveries()) {
                        var report = delivery.report();
                        if (!result.queryId().equals(report.queryId()) || report.canonicalTaskReport() == null
                                || delivery.response().get() == null || delivery.response().get().statusCode() != 200) {
                            continue;
                        }
                        TaskReport task = TaskReport.parseFrom(report.canonicalTaskReport());
                        var stats = task.getNativeTaskStats();
                        if (task.getState() == TaskState.TASK_STATE_FINISHED
                                && task.getExecutionDrainState()
                                == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                                && stats.getCacheHitCount() + stats.getCacheMissCount() > 0) {
                            assertThat(task.getAttempt().getQueryOrJobId()).isEqualTo(result.queryId());
                            observations.add(stats);
                        }
                    }
                    assertThat(observations).singleElement().satisfies(stats -> {
                        assertThat(stats.getCacheHitCount()).isEqualTo(warm ? 2 : 0);
                        assertThat(stats.getCacheMissCount()).isEqualTo(warm ? 0 : 2);
                        assertThat(stats.getCacheHitBytes() + stats.getCacheMissBytes()).isEqualTo(bytes);
                        assertThat(stats.getCacheEvictionCount() > 0).isEqualTo(eviction);
                        assertThat(stats.getCacheAdmissionRejectionCount()).isZero();
                    });
                });
    }

    private static GeneratedSqlPublicationAssertions.PublicationReceipt appendAndAwaitPublication(
            IndependentLocalProcesses processes, String table, int id) throws Exception {
        var append = processes.command("INSERT INTO spec_catalog.default." + table + " (id, content) VALUES ("
                + id + ", 'generated document " + id + "')", ResultProtocol.GRPC_TLS);
        var receipt = Awaitility.await("original INSERT " + append.queryId()).atMost(Duration.ofMinutes(2))
                .pollInterval(Duration.ofMillis(250)).ignoreException(AssertionError.class).until(() ->
                        IndependentGeneratedAppend.observe(processes, append.queryId(), "spec_catalog", "default",
                                table, "embedding", id).receipt(), java.util.Objects::nonNull);
        org.slf4j.LoggerFactory.getLogger(IndependentAiProcessesE2ETest.class)
                .info("event=verified_generated_publication rows={} receipt={}", id, receipt);
        return receipt;
    }

    private static void verifyGeneratedVectors(IndependentLocalProcesses processes, SharedAiProvider provider,
            String qualified) throws Exception {
        float[][] expected = new float[4][];
        for (int index = 0; index < expected.length; index++) {
            expected[index] = provider.directEmbedding(SharedAiProvider.DOCUMENT_PREFIX
                    + "generated document " + (index + 1));
        }
        long beforeRead = provider.requestCount("/v1/embeddings");
        try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                var result = statement.executeQuery("SELECT id, embedding FROM " + qualified + " ORDER BY id")) {
            for (int index = 0; index < expected.length; index++) {
                assertThat(result.next()).isTrue();
                assertThat(result.getInt(1)).isEqualTo(index + 1);
                var vector = result.getArray(2);
                try {
                    Object values = vector.getArray();
                    assertThat(java.lang.reflect.Array.getLength(values)).isEqualTo(expected[index].length);
                    for (int i = 0; i < expected[index].length; i++) {
                        Number value = (Number) java.lang.reflect.Array.get(values, i);
                        assertThat(value.floatValue()).isCloseTo(expected[index][i],
                                org.assertj.core.data.Offset.offset(0.00001f));
                    }
                } finally {
                    vector.free();
                }
            }
            assertThat(result.next()).isFalse();
        }
        assertThat(provider.requestCount("/v1/embeddings")).isEqualTo(beforeRead);
    }

    private static void verifyArithmetic(IndependentLocalProcesses processes, String table) throws Exception {
        var result = processes.query("SELECT id, id + 2147483647 AS wide_sum, "
                + "2147483647 + id AS reverse_sum, id - 1 AS difference, id * 2 AS product, "
                + "id / 2 AS quotient, id % 2 AS remainder, "
                + "CAST(NULL AS BIGINT) + id AS null_sum, "
                + "CAST(id AS FLOAT) + CAST(16777216 AS DOUBLE) AS float_wide_sum, "
                + "CAST(16777216 AS DOUBLE) + CAST(id AS FLOAT) AS float_reverse_sum "
                + "FROM " + table + " ORDER BY id",
                ResultProtocol.GRPC_TLS);
        var actual = rows(result.output());
        assertThat(actual).hasSize(4);
        for (int id = 0; id < 4; id++) {
            assertThat(actual.get(id)).hasSize(10);
            assertThat(actual.get(id).subList(0, 8)).containsExactly(Integer.toString(id),
                    Long.toString(2147483647L + id), Long.toString(2147483647L + id),
                    Integer.toString(id - 1), Integer.toString(id * 2),
                    Integer.toString(id / 2), Integer.toString(id % 2), "NULL");
            assertThat(Double.parseDouble(actual.get(id).get(8))).isEqualTo(16777216d + id);
            assertThat(Double.parseDouble(actual.get(id).get(9))).isEqualTo(16777216d + id);
        }
        assertThat(processes.status(result.queryId()).state()).isEqualTo("FINISHED");
    }

    private static String singleWorkerSql(String table) {
        return "SELECT id, AI_COMPLETE('" + SharedAiProvider.LOGICAL_MODEL
                + "', prompt) FROM " + table + " WHERE id = 0";
    }

    private static void requireUsageDenied(IndependentLocalProcesses processes, SharedAiProvider provider,
            String table) throws Exception {
        long before = provider.requestCount("/v1/chat/completions");
        var denied = processes.executeSql(singleWorkerSql(table), ResultProtocol.GRPC_TLS);
        assertThat(denied.exitCode()).isNotZero();
        assertThat(denied.errors()).contains("User '" + ProcessSecurityAuthority.USER
                + "' lacks USAGE_MODEL on model '" + SharedAiProvider.LOGICAL_MODEL + "'");
        assertThat(provider.requestCount("/v1/chat/completions")).isEqualTo(before);
    }

    private static void verifySingleWorkerModelCalls(
            IndependentLocalProcesses processes, SharedAiProvider provider,
            String table, String expectedWorker) throws Exception {
        long before = provider.requestCount("/v1/chat/completions");
        var result = processes.query(singleWorkerSql(table), ResultProtocol.GRPC_TLS);
        var actual = rows(result.output());
        assertThat(actual).hasSize(1);
        assertThat(actual.get(0).get(0)).isEqualTo("0");
        assertThat(actual.get(0).get(1)).isNotBlank().isNotEqualTo("NULL");
        assertProviderRequests(provider, before, 1);
        assertGovernedCallback(processes, result.queryId(), 1);
        Awaitility.await("single live Native Worker returned its physical-call evidence")
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(aiWorkers(processes, result.queryId()))
                        .containsExactly(expectedWorker));
        assertAuditAttribution(processes, result.queryId());
    }

    private static void verifySelectedCallbacks(
            IndependentLocalProcesses processes, SharedAiProvider provider, String table) throws Exception {
        long before = provider.requestCount("/v1/chat/completions");
        var result = processes.query("SELECT id, CASE WHEN id % 2 = 1 THEN AI_COMPLETE('"
                + SharedAiProvider.LOGICAL_MODEL + "', prompt) ELSE 'kept' END AS response FROM " + table,
                ResultProtocol.GRPC_TLS);
        var actual = rows(result.output());
        assertThat(actual).extracting(row -> row.get(0)).containsExactlyInAnyOrder("0", "1", "2", "3");
        for (var row : actual) {
            if (row.get(0).equals("0") || row.get(0).equals("2")) {
                assertThat(row.get(1)).isEqualTo("kept");
            } else {
                assertThat(row.get(1)).isNotBlank().isNotEqualTo("NULL");
            }
        }
        assertProviderRequests(provider, before, 2);
        assertGovernedCallback(processes, result.queryId(), 2);
        assertAuditAttribution(processes, result.queryId());
    }

    private static void executeAndVerify(
            IndependentLocalProcesses processes, SharedAiProvider provider, String table) throws Exception {
        long before = provider.requestCount("/v1/chat/completions");
        var result = processes.query("SELECT id, AI_COMPLETE('" + SharedAiProvider.LOGICAL_MODEL
                + "', prompt) AS response FROM " + table, ResultProtocol.GRPC_TLS);
        var rows = rows(result.output());
        assertThat(rows).hasSize(4);
        assertThat(rows).extracting(row -> row.get(0)).containsExactlyInAnyOrder("0", "1", "2", "3");
        rows.forEach(row -> assertThat(row.get(1)).isNotBlank().isNotEqualTo("NULL"));
        assertProviderRequests(provider, before, 4);
        assertGovernedCallback(processes, result.queryId(), 4);
        assertThat(processes.status(result.queryId()).state()).isEqualTo("FINISHED");
        assertAuditAttribution(processes, result.queryId());

        // Tiny scans correctly use one task. Two aggregate inputs require real
        // exchange boundaries without overriding cardinalities or the scheduler.
        before = provider.requestCount("/v1/chat/completions");
        var distributed = processes.query(distributedSql(table), ResultProtocol.GRPC_TLS);
        var pairs = rows(distributed.output());
        assertThat(pairs).hasSize(2);
        assertThat(pairs).extracting(row -> List.of(row.get(0), row.get(2)))
                .containsExactlyInAnyOrder(List.of("0", "2"), List.of("1", "3"));
        pairs.forEach(row -> {
            assertThat(row.get(1)).isNotBlank().isNotEqualTo("NULL");
            assertThat(row.get(3)).isNotBlank().isNotEqualTo("NULL");
            assertThat(row.get(4)).isNotBlank().isNotEqualTo("NULL");
        });
        assertProviderRequests(provider, before, 6);
        Awaitility.await("distributed Native AI task returned its physical-call evidence")
                .pollInterval(Duration.ofMillis(200)).atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(aiWorkers(processes, distributed.queryId()))
                        .isNotEmpty()
                        .isSubsetOf("local-worker-1", "local-worker-2"));
        assertThat(processes.status(distributed.queryId()).state()).isEqualTo("FINISHED");
        assertAuditAttribution(processes, distributed.queryId());
    }

    private static void assertGovernedCallback(
            IndependentLocalProcesses processes, String queryId, long selectedRows) throws Exception {
        Awaitility.await("client query release").atMost(Duration.ofSeconds(30))
                .until(() -> Boolean.TRUE.equals(processes.status(queryId).drained()));
        var profile = processes.cliReceipt(List.of("--query-diagnostics-action", "profile",
                "--query-id", queryId, "--query-profile-source", "current"), false);
        long rows = 0;
        for (var task : profile.path("attempts")) {
            for (var operator : task.path("operators")) {
                for (var cost : operator.path("jvmFunctions")) {
                    if (!cost.path("kind").asText().equals("GOVERNED")) continue;
                    for (String field : List.of("batches", "rows", "prepareNanos", "invokeNanos",
                            "transportNanos", "copiedBytes")) {
                        assertThat(cost.path(field).isIntegralNumber()).as(field).isTrue();
                        assertThat(cost.path(field).asLong()).as(field).isPositive();
                    }
                    // A short phase can fit inside one clock tick. Require its measured field.
                    for (String field : List.of("decodeNanos", "boxNanos", "wrapNanos",
                            "normalizeNanos", "writeNanos")) {
                        assertThat(cost.path(field).isIntegralNumber()).as(field).isTrue();
                        assertThat(cost.path(field).asLong()).as(field).isNotNegative();
                    }
                    assertThat(cost.path("batches").asLong()).isLessThanOrEqualTo(cost.path("rows").asLong());
                    if (cost.hasNonNull("allocatedBytes")) {
                        assertThat(cost.path("allocatedBytes").isIntegralNumber()).isTrue();
                        assertThat(cost.path("allocatedBytes").asLong()).isNotNegative();
                    }
                    rows += cost.path("rows").asLong();
                }
            }
        }
        assertThat(rows).isEqualTo(selectedRows);
    }

    private static void assertAuditAttribution(IndependentLocalProcesses processes, String queryId) {
        Awaitility.await("production terminal audit keeps its authenticated query subject")
                .atMost(Duration.ofSeconds(5)).until(() -> processes.hasAttributedQueryAudit(queryId));
    }

    private static String distributedSql(String table) {
        String projection = "SELECT id, MAX(AI_COMPLETE('" + SharedAiProvider.LOGICAL_MODEL
                + "', prompt)) AS response FROM " + table;
        return "SELECT a.id, a.response, b.id AS paired_id, b.response AS paired_response, AI_COMPLETE('"
                + SharedAiProvider.LOGICAL_MODEL + "', a.response) AS chained_response FROM ("
                + projection + " WHERE id < 2 GROUP BY id) a JOIN ("
                + projection + " WHERE id >= 2 GROUP BY id) b ON a.id + 2 = b.id";
    }

    private static List<List<String>> rows(String output) {
        return output.lines().filter(line -> line.startsWith("|")).skip(1)
                .map(line -> line.split("\\|", -1))
                .map(cells -> Arrays.stream(cells, 1, cells.length - 1).map(String::trim).toList())
                .toList();
    }

    private static void assertProviderRequests(SharedAiProvider provider, long before, int expected) {
        Awaitility.await("real model completed exactly the query's physical calls")
                .atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                        assertThat(provider.requestCount("/v1/chat/completions")).isEqualTo(before + expected));
    }

    private static Set<String> aiWorkers(IndependentLocalProcesses processes, String queryId) throws Exception {
        Set<String> workers = new HashSet<>();
        for (var delivery : processes.reports().deliveries()) {
            var report = delivery.report();
            if (!queryId.equals(report.queryId()) || report.canonicalTaskReport() == null
                    || delivery.response().get() == null || delivery.response().get().statusCode() != 200) continue;
            TaskReport canonical = TaskReport.parseFrom(report.canonicalTaskReport());
            if (canonical.getState() == TaskState.TASK_STATE_FINISHED
                    && canonical.getExecutionDrainState()
                            == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                    && canonical.getAttempt().getTaskId().equals(report.taskId())
                    && canonical.getAttempt().getQueryOrJobId().equals(queryId)
                    && canonical.getAttempt().getStageId() == report.stageId()
                    && canonical.getAttempt().getPartitionId() == report.partitionId()
                    && canonical.getUsage().getProviderAttempts() > 0
                    && canonical.getUsage().getProviderItems() > 0
                    && canonical.getUsage().getProviderRequestBytes() > 0
                    && canonical.getUsage().getProviderResponseBytes() > 0) {
                workers.add(report.workerId());
            }
        }
        return workers;
    }
}
