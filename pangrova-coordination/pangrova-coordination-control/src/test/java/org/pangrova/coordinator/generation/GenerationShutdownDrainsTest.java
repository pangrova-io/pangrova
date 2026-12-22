package org.pangrova.coordinator.generation;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.CanonicalTaskRequestTestFixture;
import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;

import static org.assertj.core.api.Assertions.assertThat;

/** Real Coordinator tracking with a controlled task-control boundary, not actual Native execution evidence. */
class GenerationShutdownDrainsTest {
    @Test
    void aPendingSealIsRetriedUntilTheExactDrainIsRetained() {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var receipt = receipt(request);
        var active = active();
        var seals = new AtomicInteger();

        DurableGenerationDispatcher.awaitShutdownDrains(active, tracker, (task, drained) -> {
            assertThat(drained).isEqualTo(receipt);
            active.remove(task);
        }, (task, timeout) -> {
            assertThat(task).isEqualTo("task");
            assertThat(timeout).isPositive().isLessThanOrEqualTo(Duration.ofSeconds(1));
            if (seals.incrementAndGet() == 1) return SchedulerCancelResult.pending();
            tracker.recordExecutionDrain(request, receipt);
            return SchedulerCancelResult.drained(receipt);
        }, Duration.ofSeconds(2));

        assertThat(active).isEmpty();
        assertThat(seals).hasValue(2);
        assertThat(tracker.executionDrainReceipt("task")).contains(receipt);
    }

    @Test
    void aRetainedExitWaitsForItsFullPublicationWithoutAnotherRemoteSeal() {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var compact = receipt(request);
        var active = active();
        var checks = new AtomicInteger();
        tracker.recordExecutionDrain(request, compact);

        DurableGenerationDispatcher.awaitShutdownDrains(active, tracker, (task, drained) -> {
            assertThat(drained).isEqualTo(compact);
            if (checks.incrementAndGet() == 1) {
                assertThat(tracker.finishedPublicationComplete(drained)).isFalse();
                var full = compact.toBuilder().setCoverage(
                        org.pangrova.protocol.v2.CoverageReport.newBuilder().setExpectedWorkUnits(1)).build();
                var report = new TaskStatusReport("task", "query", 0, 0, "READ", "worker", "FINISHED",
                        null, null, null, 1L, 1000L, null, null,
                        TaskAttemptDescriptor.from(request.taskRequest().getAttempt()), full.toByteArray());
                try (var publication = tracker.enterReportPublication(request, report, false)) {
                    tracker.recordExecutionDrain(request, full);
                    publication.accepted();
                }
            } else if (tracker.finishedPublicationComplete(drained)) {
                active.remove(task);
            }
        }, (task, timeout) -> {
            throw new AssertionError("Retained exact physical exit must not issue another remote seal");
        }, Duration.ofSeconds(2));

        assertThat(active).isEmpty();
        assertThat(checks).hasValue(2);
    }

    @Test
    void nonRetryableSealRemainsOwnedWithoutFabricatingADrain() {
        var tracker = new CoordinatorTaskTracker();
        issue(tracker);
        var active = active();
        var seals = new AtomicInteger();
        DurableGenerationDispatcher.awaitShutdownDrains(active, tracker, (task, drained) -> {
            throw new AssertionError("No physical receipt was delivered");
        }, (task, timeout) -> {
            seals.incrementAndGet();
            return SchedulerCancelResult.failed("Exact seal not accepted", false);
        }, Duration.ofMillis(200));

        assertThat(active).containsExactly("task");
        assertThat(seals).hasValue(1);
        assertThat(tracker.executionDrainReceipt("task")).isEmpty();
    }

    private static Set<String> active() {
        var active = ConcurrentHashMap.<String>newKeySet();
        active.add("task");
        return active;
    }

    private static SubmitTaskRequest issue(CoordinatorTaskTracker tracker) {
        var request = CanonicalTaskRequestTestFixture.request("task", "query", 0, 0,
                TaskKind.TASK_KIND_READ, new byte[]{1});
        tracker.openQueryIssuance("query");
        tracker.registerTask("query", "task");
        tracker.registerTaskRequest("task", request);
        tracker.bindDispatchTarget(request, TestWorkerInfoBuilder.active("worker", "localhost", 8001, 8002));
        tracker.enterTaskDispatch(request);
        tracker.sealQueryIssuance("query");
        return request;
    }

    private static TaskReport receipt(SubmitTaskRequest request) {
        return TaskReport.newBuilder().setAttempt(request.taskRequest().getAttempt())
                .setState(TaskState.TASK_STATE_FINISHED).setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
    }
}
