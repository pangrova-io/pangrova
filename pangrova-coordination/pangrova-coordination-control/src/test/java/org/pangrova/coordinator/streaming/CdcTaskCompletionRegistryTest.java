package org.pangrova.coordinator.streaming;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.TaskReport;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CdcTaskCompletionRegistryTest {

    @Test
    void terminalReportWakesTheExactWaiterAndUpdatesTaskState() throws Exception {
        var tracker = new CoordinatorTaskTracker();
        var expected = request();
        String queryId = expected.taskRequest().getAttempt().getQueryOrJobId();
        String taskId = expected.taskRequest().getAttempt().getTaskId();
        tracker.registerTask(queryId, taskId);
        tracker.registerTaskRequest(taskId, expected);
        tracker.bindDispatchTarget(expected, org.pangrova.coordinator.worker.TestWorkerInfoBuilder
                .active("worker-1", "worker-host", 8080, 9090));
        tracker.enterTaskDispatch(expected);
        tracker.markScheduled(queryId, taskId);
        var registry = new CdcTaskCompletionRegistry(tracker);
        var report = report(expected);
        var running = new TaskStatusReport(taskId, queryId, report.stageId(), report.partitionId(),
                report.taskType(), report.workerId(), "RUNNING", null, null, null, 1, 1, null, null,
                report.attempt(), null);

        try (var waiter = registry.registerWaiter(taskId)) {
            assertThat(registry.activeWaiterCount()).isOne();
            assertThatThrownBy(() -> registry.registerWaiter(taskId))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("already has a local waiter");
            assertThat(registry.accept(expected, running, Optional.empty())).isTrue();
            assertThat(registry.accept(expected, report, Optional.empty())).isFalse();
            assertThatThrownBy(() -> waiter.await(Duration.ZERO)).isInstanceOf(TimeoutException.class);
            assertThat(registry.accept(expected, report, canonical(expected))).isTrue();

            var completed = waiter.await(Duration.ofSeconds(1));
            assertThat(completed).isEqualTo(new CdcTaskCompletionRegistry.CompletedTask(expected, report));
            assertThat(tracker.getTaskState(queryId, taskId).name()).isEqualTo("FINISHED");
            completed.requirePlannedTask(expected.taskRequest());
            waiter.retireCompletedTask(completed);
        }
        assertThat(registry.activeWaiterCount()).isZero();
        assertThat(tracker.isRetiredDrainedAttempt(queryId, taskId, report.attempt())).isTrue();
        assertThat(tracker.acknowledgesExecutionDrain(report)).isTrue();
    }

    private static SubmitTaskRequest request() {
        var original = org.pangrova.coordinator.CanonicalTaskRequestTestFixture.request(
                "task", "query", 0, 0,
                org.pangrova.protocol.v2.TaskKind.TASK_KIND_CDC_INGEST, new byte[]{1});
        return SubmitTaskRequest.from(original.taskRequest().toBuilder().setCdcIngest(
                org.pangrova.protocol.v2.CdcIngestBinding.newBuilder().setSourceProvider("kafka")
                        .setSourceIncarnation("original").setFormatId("debezium-json")
                        .addRanges(org.pangrova.protocol.v2.CdcSourceRange.newBuilder().setTopic("orders")
                                .setStartOffset(0).setEndOffset(1))).build());
    }

    private static TaskReport canonical(SubmitTaskRequest expected) {
        var binding = expected.taskRequest().getCdcIngest();
        var observation = org.pangrova.protocol.v2.CdcEventTimeReport.newBuilder()
                .setSourceProvider(binding.getSourceProvider()).setSourceIncarnation(binding.getSourceIncarnation())
                .setFormatId(binding.getFormatId()).addRanges(
                        org.pangrova.protocol.v2.CdcRangeEventTime.newBuilder().setRange(binding.getRanges(0)));
        return TaskReport.newBuilder().setAttempt(expected.taskRequest().getAttempt()).setCdcEventTime(observation)
                .setState(org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(org.pangrova.protocol.v2.TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED)
                .setExecutionDrainState(org.pangrova.protocol.v2.ExecutionDrainState
                        .EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED).build();
    }

    private static TaskStatusReport report(SubmitTaskRequest expected) {
        var attempt = expected.taskRequest().getAttempt();
        return new TaskStatusReport(attempt.getTaskId(), attempt.getQueryOrJobId(),
                attempt.getStageId(), attempt.getPartitionId(), "CDC_INGEST", "worker-1",
                "FINISHED", null, null, null, 2, 1, null, null,
                TaskAttemptDescriptor.from(attempt), canonical(expected).toByteArray());
    }
}
