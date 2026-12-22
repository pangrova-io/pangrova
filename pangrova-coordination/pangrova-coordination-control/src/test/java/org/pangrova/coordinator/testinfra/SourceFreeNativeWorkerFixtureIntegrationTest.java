package org.pangrova.coordinator.testinfra;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.testing.testkit.constants.TestObservability;
import org.pangrova.worker.jni.NativeRuntime;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@org.junit.jupiter.api.Tag("native-required")
class SourceFreeNativeWorkerFixtureIntegrationTest {
    @TempDir Path directory;

    @Test
    void closeAndReinitializeExecutesConstantsAndCapturesActualNativeTerminalReports() throws Exception {
        runConstant("first");
        assertThat(NativeRuntime.isInitialized()).isFalse();
        runConstant("second");
        assertThat(NativeRuntime.isInitialized()).isFalse();
    }

    @Test
    void activeOwnerCannotBeBorrowedOrShutDownByAnotherFixture() throws Exception {
        try (var worker = new SourceFreeNativeWorkerFixture("owner", directory)) {
            assertThatThrownBy(() -> new SourceFreeNativeWorkerFixture("intruder", directory))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("another Native runtime owner");
            assertThat(NativeRuntime.isInitialized()).isTrue();
        }
        assertThat(NativeRuntime.isInitialized()).isFalse();
    }

    @Test
    void closingUnconsumedOutputDrainsActualReportsAndAllowsReinitialization() throws Exception {
        try (var worker = new SourceFreeNativeWorkerFixture("w1", directory.resolve("unconsumed"));
                var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
            remote.setControlEpochSupplier(() -> 1L);
            remote.setExecutionOwnerResolver(ignored -> new org.pangrova.protocol.rest.task.ExecutionOwnerIdentity(
                    "test-coordinator", "test-incarnation", 1L));
            var workers = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
            workers.registerWorker(worker.workerInfo());
            var tracker = new CoordinatorTaskTracker();
            var dispatcher = new QueryDispatcher(SourceFreeQueryFixture.withPolicies(
                    QueryDispatcherContext.withDefaults(new SqlCompiler(), null, null, null, remote,
                            new TaskScheduler(new LoadBalancedStrategy(), ignoredTenantForPlacement -> java.util.Optional.empty()), workers, tracker,
                            null, null, null, 30L)), null, null);
            var queries = worker.connectAsync(dispatcher, tracker, workers);
            var response = queries.submitQuery("unconsumed", "SELECT 1", SourceFreeQueryFixture.session("unconsumed"));
            assertThat(response.resultEndpoint()).isNotNull();
            var issuedIds = tracker.getTaskIds("unconsumed");
            assertThat(issuedIds).hasSize(1);
            String issuedTaskId = issuedIds.iterator().next();
            var issued = tracker.getTaskRequest(issuedTaskId).taskRequest();
            assertThat(response.resultEndpoint().ticket()).isEqualTo(worker.resultTicket(issued));
            assertThat(response.resultEndpoint().ticket()).isNotEqualTo(issuedTaskId);
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(5))
                    .until(() -> worker.taskManager().getRunningTaskCount() == 1);
            assertThat(worker.taskManager().getRunningTaskCount()).isEqualTo(1);
            worker.close();
            assertThat(NativeRuntime.isInitialized()).isFalse();
            assertThat(worker.reports()).anySatisfy(report -> {
                assertThat(report.taskId()).isEqualTo(issuedTaskId);
                assertThat(report.state()).isEqualTo("CANCELLED");
                assertThat(report.canonicalTaskReport()).isNotEmpty();
                assertThat(TaskReport.parseFrom(report.canonicalTaskReport()).getAttempt())
                        .isEqualTo(issued.getAttempt());
            });
        }
        runConstant("after-unconsumed");
    }

    @Test
    void namedNestedSamplesCrossActualNativeFlightWithoutLosingNullsOrEventTime() throws Exception {
        runNative("nested-sample-results", """
                SELECT ARRAY[
                    STRUCT(time_ns => 1152921504606846979, confidence => CAST(NULL AS DOUBLE)),
                    STRUCT(time_ns => 1152921504606846981, confidence => CAST(0 AS DOUBLE))
                ] AS detections
                """, rows -> {
                    assertThat(rows).hasSize(1);
                    assertThat(rows.get(0)).hasSize(1);
                    List<?> detections = (List<?>) rows.get(0).get(0);
                    assertThat(detections).hasSize(2);
                    Map<?, ?> firstDetection = (Map<?, ?>) detections.get(0);
                    Map<?, ?> secondDetection = (Map<?, ?>) detections.get(1);
                    assertThat(firstDetection.get("time_ns")).isEqualTo(1152921504606846979L);
                    // Arrow Java materializes NULL struct children without a map entry.
                    assertThat(firstDetection.get("confidence")).isNull();
                    assertThat(secondDetection.get("time_ns")).isEqualTo(1152921504606846981L);
                    assertThat(secondDetection.get("confidence")).isEqualTo(0.0);
                });
    }

    @Test
    void fixedTensorBytesAreNotReinterpretedByNativeBinaryFlight() throws Exception {
        runNative("fixed-tensor-native-flight", """
                SELECT X'000000003f800000c020000040500000' AS tensor,
                       CAST(X'' AS VARBINARY) AS empty_tensor,
                       CAST(NULL AS VARBINARY) AS missing_tensor
                """, rows -> {
                    assertThat(rows).hasSize(1);
                    assertThat((byte[]) rows.get(0).get(0)).containsExactly(
                            java.util.HexFormat.of().parseHex("000000003f800000c020000040500000"));
                    assertThat((byte[]) rows.get(0).get(1)).isEmpty();
                    assertThat(rows.get(0).get(2)).isNull();
                });
    }

    @Test
    void nativeAsOfMatchesOnlyTheSelectedGroupAndUsesPastForEqualDistanceAtSignedBoundary() throws Exception {
        String sql = """
                SELECT r.ref_id, o.obs_id FROM (VALUES
                    (CAST(1 AS BIGINT), CAST(7 AS BIGINT), CAST(100 AS BIGINT)),
                    (CAST(2 AS BIGINT), CAST(9 AS BIGINT), CAST(9223372036854775805 AS BIGINT)),
                    (CAST(3 AS BIGINT), CAST(8 AS BIGINT), CAST(100 AS BIGINT)),
                    (CAST(4 AS BIGINT), CAST(10 AS BIGINT), CAST(100 AS BIGINT)),
                    (CAST(5 AS BIGINT), CAST(NULL AS BIGINT), CAST(100 AS BIGINT))
                ) AS r(ref_id, episode, frame_ns)
                LEFT ASOF JOIN (VALUES
                    (CAST(9 AS BIGINT), CAST(9223372036854775807 AS BIGINT), CAST(1 AS BIGINT), CAST(42 AS BIGINT)),
                    (CAST(7 AS BIGINT), CAST(105 AS BIGINT), CAST(1 AS BIGINT), CAST(13 AS BIGINT)),
                    (CAST(9 AS BIGINT), CAST(9223372036854775803 AS BIGINT), CAST(2 AS BIGINT), CAST(41 AS BIGINT)),
                    (CAST(10 AS BIGINT), CAST(102 AS BIGINT), CAST(1 AS BIGINT), CAST(51 AS BIGINT)),
                    (CAST(7 AS BIGINT), CAST(95 AS BIGINT), CAST(3 AS BIGINT), CAST(11 AS BIGINT)),
                    (CAST(50 AS BIGINT), CAST(100 AS BIGINT), CAST(0 AS BIGINT), CAST(99 AS BIGINT)),
                    (CAST(7 AS BIGINT), CAST(95 AS BIGINT), CAST(2 AS BIGINT), CAST(12 AS BIGINT))
                ) AS o(episode, obs_ns, seq, obs_id)
                MATCH_CONDITION (r.frame_ns >= o.obs_ns)
                ON r.episode = o.episode TOLERANCE_NS 5 TIE_BREAK BY (o.seq, o.obs_id)
                """;
        runNative("real-asof-past", sql, rows -> {
            assertThat(rows).hasSize(5);
            assertThat(nativeTemporalRows(rows)).containsEntry(1L, 12L).containsEntry(2L, 41L)
                    .containsEntry(3L, null).containsEntry(4L, null).containsEntry(5L, null);
        });
        runNative("real-asof-nearest", sql + " MODE NEAREST", rows -> {
            assertThat(rows).hasSize(5);
            assertThat(nativeTemporalRows(rows)).containsEntry(1L, 12L).containsEntry(2L, 41L)
                    .containsEntry(3L, null).containsEntry(4L, 51L).containsEntry(5L, null);
        });
    }

    private static Map<Long, Long> nativeTemporalRows(List<List<Object>> rows) {
        var keyed = new java.util.HashMap<Long, Long>();
        for (var row : rows) {
            var reference = ((Number) row.get(0)).longValue();
            assertThat(keyed).doesNotContainKey(reference);
            keyed.put(reference, row.get(1) == null ? null : ((Number) row.get(1)).longValue());
        }
        return keyed;
    }

    @Test
    void existingNativeSqlReconcilesBoundedTemporalExampleWithoutCrossEpisodeMatch() throws Exception {
        runTemporalCase("temporal-past", false, 10, 90L);
        runTemporalCase("temporal-nearest", true, 10, 104L);
        runTemporalCase("temporal-missing", true, 3, null);
    }

    private void runTemporalCase(String id, boolean nearest, int tolerance, Long expected) throws Exception {
        // Reference only: the current relational operators implement this tiny
        // case. A windowed join against arbitrarily large sensor groups is not
        // the production ASOF algorithm or admission contract.
        String query = """
                WITH reference_rows AS (
                    SELECT * FROM (VALUES ('A', CAST(100 AS BIGINT))) AS r(episode_id, sample_time)
                ),
                observation_rows AS (
                    SELECT * FROM (VALUES
                        ('A', CAST(104 AS BIGINT)),
                        ('B', CAST(99 AS BIGINT)),
                        ('A', CAST(90 AS BIGINT))
                    ) AS c(episode_id, observed_time)
                ),
                ranked AS (
                    SELECT c.observed_time, ROW_NUMBER() OVER (
                        PARTITION BY r.episode_id ORDER BY ABS(c.observed_time - r.sample_time), c.observed_time
                    ) AS nearest_rank
                    FROM reference_rows AS r
                    LEFT JOIN observation_rows AS c ON c.episode_id = r.episode_id
                        AND ABS(c.observed_time - r.sample_time) <= %d %s
                )
                SELECT observed_time FROM ranked WHERE nearest_rank = 1
                """.formatted(tolerance, nearest ? "" : "AND c.observed_time <= r.sample_time");
        runNative(id, query, rows -> {
            assertThat(rows).hasSize(1);
            assertThat(rows.get(0)).hasSize(1);
            assertThat(rows.get(0).get(0)).isEqualTo(expected);
        });
    }

    private void runConstant(String queryId) throws Exception {
        runNative(queryId, "SELECT 42", rows -> assertThat(rows).singleElement()
                .satisfies(row -> assertThat(((Number) row.get(0)).intValue()).isEqualTo(42)));
    }

    private void runNative(String queryId, String sql, Consumer<List<List<Object>>> verify) throws Exception {
        try (var worker = new SourceFreeNativeWorkerFixture("w1", directory.resolve(queryId));
                var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
            remote.setControlEpochSupplier(() -> 1L);
            remote.setExecutionOwnerResolver(ignored -> new org.pangrova.protocol.rest.task.ExecutionOwnerIdentity(
                    "test-coordinator", "test-incarnation", 1L));
            var workers = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
            workers.registerWorker(worker.workerInfo());
            var tracker = new CoordinatorTaskTracker();
            var dispatcher = new QueryDispatcher(SourceFreeQueryFixture.withPolicies(
                    QueryDispatcherContext.withDefaults(new SqlCompiler(), null, null, null, remote,
                            new TaskScheduler(new LoadBalancedStrategy(), ignoredTenantForPlacement -> java.util.Optional.empty()), workers, tracker,
                            null, null, null, 30L)), null, null);
            worker.connect(dispatcher, tracker, workers);
            var result = worker.execute(dispatcher, new QueryStateMachine(), sql,
                    SourceFreeQueryFixture.session(queryId));
            verify.accept(worker.rows(result));
            var terminal = worker.reports().stream().filter(report -> report.state().equals("FINISHED"))
                    .findFirst().orElseThrow();
            TaskReport report = TaskReport.parseFrom(terminal.canonicalTaskReport());
            assertThat(report.getReportOrigin()).isEqualTo(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE);
            assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
            assertThat(report.getAttempt().getTaskId()).isEqualTo(terminal.taskId());
            assertThat(dispatcher.dagEngine().isQueryComplete(queryId)).isTrue();
        }
    }
}
