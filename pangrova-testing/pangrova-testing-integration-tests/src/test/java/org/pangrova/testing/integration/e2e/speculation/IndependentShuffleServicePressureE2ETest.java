package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.common.client.enums.CancelOutcome;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.OperatorStats;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Production Shuffle JVMs sharing PostgreSQL and object storage during a held result stream. */
@E2ETest
@ResourceLock("pangrova-shuffle-acceptance-aws-properties")
class IndependentShuffleServicePressureE2ETest extends ContainerTestBase {
    private static final Logger LOG = LoggerFactory.getLogger(IndependentShuffleServicePressureE2ETest.class);
    private static final int ROWS = 8192;
    private static final int SPILL_ROWS = 112 * 1024;
    private static final Duration SPILL_TIMEOUT = Duration.ofMinutes(3);
    private static final int PAYLOAD_BYTES = 9216;
    private static final Duration TIMEOUT = Duration.ofSeconds(90);
    private static final String TABLE = "spec_catalog.default.shuffle_pressure";

    @Test
    void twoServicesCompleteConcurrentWorkWhileALargeFlightReadIsPaused() throws Exception {
        try (var processes = IndependentLocalProcesses.pairedRemoteShuffle()) {
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                seedInputs(processes);
                processes.startSecondWorker();
                verifyPressure(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Independent Shuffle diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void seedInputs(IndependentLocalProcesses processes) throws Exception {
        seedInputs(processes, ROWS);
    }

    private static void seedInputs(IndependentLocalProcesses processes, int rows) throws Exception {
        var flight = ResultProtocol.GRPC_TLS;
        processes.command("CREATE TABLE " + TABLE + " (id BIGINT)", flight);
        for (int first = 0; first < rows; first += rows / 4) {
            processes.command("INSERT INTO " + TABLE + " SELECT n FROM GENERATE_SERIES("
                    + first + ", " + (first + rows / 4 - 1) + ") AS s(n)", flight);
        }
    }

    private static void seedSpillInputs(IndependentLocalProcesses cluster) throws Exception {
        var flight = ResultProtocol.GRPC_TLS;
        cluster.command("CREATE TABLE " + TABLE + " (id BIGINT, sort_key VARCHAR)", flight);
        // Two balanced scans leave headroom for the exchange. The composite keys are unique and
        // total 224 MiB before the BIGINTs, exceeding even the entire 192 MiB Worker budget.
        int half = SPILL_ROWS / 2;
        for (int first : List.of(0, half)) {
            String key = (first == 0 ? "a" : "b").repeat(2048);
            cluster.command("INSERT INTO " + TABLE + " SELECT n, CAST('" + key
                    + "' AS VARCHAR) FROM GENERATE_SERIES(" + first + ", " + (first + half - 1) + ") AS s(n)", flight);
        }
    }

    @Test
    void cancelledVeloxSpillDrainsAndTheSameWorkersSortAgain() throws Exception {
        try (var cluster = IndependentLocalProcesses.limitedForSpill()) {
            try {
                cluster.startCoordinatorAndFirstWorker();
                cluster.createSourceCatalog();
                seedSpillInputs(cluster);
                cluster.startSecondWorker();
                awaitScratchRelease(cluster);
                var workers = cluster.reports().registrations().stream()
                        .filter(reg -> reg.response().get() != null && reg.response().get().statusCode() == 200)
                        .map(reg -> reg.request())
                        .collect(Collectors.toMap(request -> request.workerId(),
                                request -> request.workerExecutionIdentity().toProto(), (original, replay) -> {
                                    assertThat(replay).isEqualTo(original);
                                    return original;
                                }));
                assertThat(workers).hasSize(2);
                // Both runs sort the same stored columns and return only the original BIGINT.
                String sort = "SELECT id FROM " + TABLE + " ORDER BY sort_key DESC, id DESC";
                awaitSpillCapacity(cluster, workers);
                cancelDuringSpill(cluster, sort);
                awaitScratchRelease(cluster);
                awaitSpillCapacity(cluster, workers);
                sortAndCheckSpill(cluster, sort, workers);
                awaitScratchRelease(cluster);
                assertThat(cluster.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Independent Velox spill diagnostics at " + cluster.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void awaitSpillCapacity(IndependentLocalProcesses cluster,
            Map<String, WorkerExecutionIdentity> workers) {
        long afterDrain = System.nanoTime();
        await("fresh idle scan slots on the same Worker processes").atMost(TIMEOUT).until(() -> {
            var ready = new HashSet<String>();
            for (var heartbeat : cluster.reports().heartbeats()) {
                var response = heartbeat.response().get();
                if (heartbeat.receivedNanos() < afterDrain || response == null || response.statusCode() != 200) {
                    continue;
                }
                var request = heartbeat.request();
                assertThat(workers).containsEntry(request.workerId(), request.workerExecutionIdentity().toProto());
                if (request.inFlightTaskCount() == 0 && request.availableMemoryBytes() >= (64L << 20)
                        && "NONE".equals(request.memoryPressure())) {
                    ready.add(request.workerId());
                } else {
                    ready.remove(request.workerId());
                }
            }
            return ready.equals(workers.keySet());
        });
    }

    private static void cancelDuringSpill(IndependentLocalProcesses cluster, String sort) throws Exception {
        try (var client = cluster.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var query = client.beginQuery(sort, Map.of());
            var id = query.submission().queryId();
            long deadline = System.currentTimeMillis() + SPILL_TIMEOUT.toMillis();
            var nextStatus = new AtomicLong(System.nanoTime());
            await("a real nonempty Velox spill before cancellation for " + id)
                    .pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(10)).atMost(SPILL_TIMEOUT)
                    .until(() -> {
                        for (var delivery : cluster.reports().deliveries()) {
                            var report = delivery.report();
                            if (id.equals(report.queryId()) && "FAILED".equals(report.state())) {
                                throw new IllegalStateException("Task " + report.taskId() + " failed before spill for "
                                        + id + " on " + report.workerId() + ": " + report.error());
                            }
                        }
                        if (hasSpilledFile(cluster.workerSpillRoots())) return true;
                        // Dispatch can fail before there is a Worker task to report a failure.
                        long now = System.nanoTime();
                        if (now - nextStatus.get() >= 0) {
                            var status = client.getQueryStatus(id);
                            if (status.lifecycleState().terminal()) {
                                throw new IllegalStateException("Query " + id + " ended before spill: "
                                        + status.state() + " " + status.error());
                            }
                            nextStatus.set(now + Duration.ofMillis(250).toNanos());
                        }
                        return false;
                    });
            assertThat(query.cancel()).isEqualTo(CancelOutcome.CANCEL_ACCEPTED);
            requireDrain(query, deadline, "CANCELLED");
            LOG.info("event=independent_velox_spill_cancel query={} drained=true", id);
        }
    }

    private static boolean hasSpilledFile(List<Path> roots) throws IOException {
        for (var root : roots) {
            try (var tasks = Files.newDirectoryStream(root, "velox-task-*")) {
                for (var task : tasks) {
                    try (var files = Files.newDirectoryStream(task)) {
                        for (var file : files) {
                            if (!Files.isRegularFile(file)) continue;
                            long size = Files.size(file);
                            if (size > 0) {
                                LOG.info("event=velox_spill_observed root={} bytes={}", root.getFileName(), size);
                                return true;
                            }
                        }
                    } catch (NoSuchFileException released) {
                        // A different scan attempt can drain and remove its own directory during the sample.
                    }
                }
            }
        }
        return false;
    }

    private static void requireDrain(QueryExecution query, long deadline, String terminal) {
        var status = query.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        while (!Boolean.TRUE.equals(status.drained())) {
            status = query.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        }
        assertThat(status.state()).isEqualTo(terminal);
    }

    private static void awaitScratchRelease(IndependentLocalProcesses cluster) {
        await("Velox scratch and tenant reservation retirement").atMost(TIMEOUT).untilAsserted(() -> {
            assertThat(cluster.activeTenantReservations()).isZero();
            for (var root : cluster.workerSpillRoots()) {
                try (var tasks = Files.newDirectoryStream(root, "velox-task-*")) {
                    assertThat(tasks.iterator().hasNext()).as("remaining tasks in %s", root).isFalse();
                }
            }
        });
    }

    private static void sortAndCheckSpill(IndependentLocalProcesses cluster, String sort,
                                          Map<String, WorkerExecutionIdentity> workers) throws Exception {
        try (var client = cluster.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var query = client.beginQuery(sort, Map.of());
            var id = query.submission().queryId();
            long deadline = System.currentTimeMillis() + SPILL_TIMEOUT.toMillis();
            int expected = SPILL_ROWS;
            try (var rows = client.openResult(ProcessQueryResults.awaitResult(query, deadline), deadline)) {
                while (rows.next()) {
                    expected--;
                    assertThat(((Number) rows.value(0)).longValue()).isEqualTo((long) expected);
                }
            }
            assertThat(expected).isZero();
            requireDrain(query, deadline, "FINISHED");
            ProcessQueryResults.assertBothWorkersFinishedAndDrained(cluster, id);
            var seen = new HashSet<String>();
            long sortSpill = 0;
            for (var delivery : cluster.reports().deliveries()) {
                var report = delivery.report();
                var response = delivery.response().get();
                if (!id.equals(report.queryId()) || report.canonicalTaskReport() == null
                        || response == null || response.statusCode() != 200) continue;
                var task = TaskReport.parseFrom(report.canonicalTaskReport());
                if (task.getState() != TaskState.TASK_STATE_FINISHED
                        || task.getExecutionDrainState()
                            != ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                        || !seen.add(task.getAttempt().getTaskId())) continue;
                assertThat(task.getAttempt().getQueryOrJobId()).isEqualTo(id);
                assertThat(task.getAttempt().getTaskId()).isEqualTo(report.taskId());
                assertThat(workers).containsEntry(report.workerId(), task.getAttempt().getWorkerExecutionIdentity());
                var stats = task.getNativeTaskStats();
                var operators = stats.getOperatorStatsList();
                assertThat(stats.getSpillBytes()).isEqualTo(
                        operators.stream().mapToLong(OperatorStats::getSpillBytes).sum());
                sortSpill += operators.stream().filter(op -> "OrderBy".equals(op.getOperatorType()))
                        .mapToLong(OperatorStats::getSpillBytes).sum();
            }
            assertThat(sortSpill).as("Velox OrderBy spill for %s", id).isPositive();
            LOG.info("event=independent_velox_spill query={} rows={} sortSpillBytes={}", id, SPILL_ROWS, sortSpill);
        }
    }

    private static void verifyPressure(IndependentLocalProcesses processes) throws Exception {
        var observedQueryId = new AtomicReference<String>();
        try (var slow = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
                var fast = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
                var release = processes.reports().holdReports(report -> "OUTPUT".equals(report.taskType())
                        && report.terminalEvidence() != null
                        && report.terminalEvidence().report().getExecutionDrainState()
                                == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                        && (observedQueryId.get() == null || report.queryId().equals(observedQueryId.get())))) {
            long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
            String widePayload = "CAST('" + "x".repeat(PAYLOAD_BYTES) + "' AS VARCHAR)";
            var held = slow.beginQuery("SELECT id, " + widePayload + " FROM " + TABLE
                    + " GROUP BY id ORDER BY id", Map.of());
            String heldId = held.submission().queryId();
            observedQueryId.set(heldId);
            var endpoint = ProcessQueryResults.awaitResult(held, deadline);
            var serviceSlots = new HashSet<Integer>();
            serviceSlots.add(Math.floorMod(heldId.hashCode(), 2));
            try (var cursor = slow.openResult(endpoint, deadline)) {
                assertThat(cursor.next()).isTrue();
                assertThat(processes.remoteShuffleObjectsReleased()).isFalse();
                assertThat(processes.status(heldId).drained()).isFalse();
                assertThat(processes.activeTenantReservations()).isOne();
                for (int index = 0; index < 20; index++) {
                    var live = fast.beginQuery("SELECT COUNT(*) FROM (SELECT id FROM " + TABLE
                            + " GROUP BY id) AS keys", Map.of());
                    serviceSlots.add(Math.floorMod(live.submission().queryId().hashCode(), 2));
                    ProcessQueryResults.consumeAndDrain(fast, live, ProcessQueryResults.awaitResult(live, deadline),
                            List.of((long) ROWS), deadline);
                }
                assertThat(serviceSlots).containsExactlyInAnyOrder(0, 1);
                assertThat(processes.status(heldId).drained()).isFalse();
                assertThat(processes.activeTenantReservations()).isOne();
                int row = 0;
                do {
                    assertThat(((Number) cursor.value(0)).intValue()).isEqualTo(row++);
                    assertThat(cursor.value(1).toString()).hasSize(PAYLOAD_BYTES);
                } while (cursor.next());
                assertThat(row).isEqualTo(ROWS);
            }
            release.close();
            var status = held.awaitStatus(QueryWaitTarget.DRAINED, deadline);
            while (!Boolean.TRUE.equals(status.drained())) {
                assertThat(status.state()).isNotIn("FAILED", "CANCELLED");
                status = held.awaitStatus(QueryWaitTarget.DRAINED, deadline);
            }
            assertThat(status.state()).isEqualTo("FINISHED");
            await("both Shuffle services have cleared their shared object storage")
                    .atMost(TIMEOUT).untilAsserted(() -> {
                        assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
                        assertThat(processes.activeTenantReservations()).isZero();
                    });
            assertThat(processes.reports().forwardingFailures()).isEmpty();
            LOG.info("event=independent_shuffle_pressure routes={} drainedQueries={} heldRows={} payloadBytes={}",
                    serviceSlots, 21, ROWS, (long) ROWS * PAYLOAD_BYTES);
        }
    }
}
