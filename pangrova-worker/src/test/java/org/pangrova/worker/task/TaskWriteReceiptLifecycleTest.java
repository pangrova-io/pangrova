package org.pangrova.worker.task;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.error.ErrorDetail;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.NativeTaskStats;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.worker.catalog.CatalogResourceResolver;
import org.pangrova.worker.write.NativeWriteExecutor;
import org.pangrova.protocol.v2.TaskRequest;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the real Java handoff/report/discard path at the verified Native release boundary. */
class TaskWriteReceiptLifecycleTest {
    private static final byte[] ORIGINAL = {1, 2, 3};

    @Test
    void successfulReleaseRetainsOriginalFragmentForAnIdenticalTerminalDeliveryRetry() {
        var info = task();
        var resolver = new ReleasingCatalog();
        try (var writer = new NativeWriteExecutor(resolver)) {
            writer.publishCommitMetadataForTask(info.request().taskRequest().getAttempt().getTaskId(), ORIGINAL);
            info.compareAndSetState(org.pangrova.worker.enums.TaskState.RECEIVED,
                    org.pangrova.worker.enums.TaskState.FINISHING);
            release(writer, info);
            assertThat(info.resourcesReleased()).isTrue();
            assertThat(resolver.released).isTrue();
            assertThat(writer.drainCommitMetadataForTask(info.request().taskRequest().getAttempt().getTaskId())).isEmpty();
            info.compareAndSetState(org.pangrova.worker.enums.TaskState.FINISHING,
                    org.pangrova.worker.enums.TaskState.FINISHED);
            var reports = new ArrayList<org.pangrova.protocol.rest.task.TaskStatusReport>();
            var firstFailure = new AtomicBoolean(true);
            var collector = new TaskStatusCollector(report -> {
                reports.add(report);
                if (firstFailure.getAndSet(false)) throw new IllegalStateException("delivery unavailable");
            }, "worker");
            assertThatThrownBy(() -> collector.reportStatus(info, "FINISHED", null))
                    .isInstanceOf(IllegalStateException.class).hasMessage("delivery unavailable");
            collector.reportStatus(info, "FINISHED", null);
            assertThat(reports).hasSize(2);
            assertThat(reports.get(0).writeResult().commitMetadata()).containsExactly(ORIGINAL);
            assertThat(reports.get(1)).isEqualTo(reports.get(0));
            byte[] borrowed = info.commitMetadata();
            borrowed[0] = 9;
            assertThat(info.commitMetadata()).containsExactly(ORIGINAL);
        }
    }

    @Test
    void unsuccessfulLogicalOutcomesDiscardTransientFragmentsAfterActualRelease() {
        for (var state : List.of(org.pangrova.worker.enums.TaskState.CANCELLING,
                org.pangrova.worker.enums.TaskState.FAILED)) {
            var info = task();
            var resolver = new ReleasingCatalog();
            try (var writer = new NativeWriteExecutor(resolver)) {
                String taskId = info.request().taskRequest().getAttempt().getTaskId();
                writer.publishCommitMetadataForTask(taskId, ORIGINAL);
                info.compareAndSetState(org.pangrova.worker.enums.TaskState.RECEIVED, state);
                release(writer, info);
                assertThat(info.commitMetadata()).isNull();
                assertThat(resolver.released).isTrue();
                assertThat(writer.drainCommitMetadataForTask(taskId)).isEmpty();
                if (state == org.pangrova.worker.enums.TaskState.CANCELLING) {
                    info.compareAndSetState(state, org.pangrova.worker.enums.TaskState.CANCELLED);
                }
                var reports = new RecordingTaskStatusReporter();
                var collector = new TaskStatusCollector(reports, "worker");
                collector.reportWorkerTerminalStatus(info,
                        info.getState().name(), new ErrorDetail("TASK_CANCELLED", "Cancellation", "Stopped"));
                assertThat(reports.reports()).singleElement().satisfies(report -> {
                    assertThat(report.writeResult().commitMetadata()).isEmpty();
                    assertThat(report.state()).isEqualTo(info.getState().name());
                    var published = report.canonicalStatus();
                    var sealed = collector.controlDrainReceipt(info).orElseThrow();
                    assertThat(org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals
                            .compactExecutionDrainReceipt(sealed))
                            .isEqualTo(org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals
                                    .compactExecutionDrainReceipt(published));
                });
            }
        }
    }

    @Test
    void failedConnectorReleaseRetainsUntransferredFragmentForTheSameReleaseRetry() {
        var info = task();
        var resolver = new ReleasingCatalog();
        resolver.failRelease = true;
        try (var writer = new NativeWriteExecutor(resolver)) {
            writer.publishCommitMetadataForTask(info.request().taskRequest().getAttempt().getTaskId(), ORIGINAL);
            info.compareAndSetState(org.pangrova.worker.enums.TaskState.RECEIVED,
                    org.pangrova.worker.enums.TaskState.FINISHING);
            assertThatThrownBy(() -> release(writer, info))
                    .isInstanceOf(IllegalStateException.class).hasMessage("connector release unavailable");
            assertThat(info.resourcesReleased()).isFalse();
            assertThat(info.commitMetadata()).isNull();
            assertThat(info.executorHandle()).isZero();
            resolver.failRelease = false;
            release(writer, info);
            assertThat(info.resourcesReleased()).isTrue();
            assertThat(info.commitMetadata()).containsExactly(ORIGINAL);
            assertThat(writer.drainCommitMetadataForTask(info.request().taskRequest().getAttempt().getTaskId())).isEmpty();
        }
    }

    @Test
    void cancellationAfterJoinedTransferDiscardsTheUnpublishedOriginalFragment() {
        var info = task();
        try (var writer = new NativeWriteExecutor(new ReleasingCatalog())) {
            writer.publishCommitMetadataForTask(info.request().taskRequest().getAttempt().getTaskId(), ORIGINAL);
            info.compareAndSetState(org.pangrova.worker.enums.TaskState.RECEIVED,
                    org.pangrova.worker.enums.TaskState.FINISHING);
            release(writer, info);
            assertThat(info.commitMetadata()).containsExactly(ORIGINAL);
            info.compareAndSetState(org.pangrova.worker.enums.TaskState.FINISHING,
                    org.pangrova.worker.enums.TaskState.CANCELLING);
            info.compareAndSetState(org.pangrova.worker.enums.TaskState.CANCELLING,
                    org.pangrova.worker.enums.TaskState.CANCELLED);
            assertThat(info.commitMetadata()).isNull();
            var reports = new RecordingTaskStatusReporter();
            new TaskStatusCollector(reports, "worker").reportWorkerTerminalStatus(info,
                    "CANCELLED", new ErrorDetail("TASK_CANCELLED", "Cancellation", "Stopped"));
            assertThat(reports.reports()).singleElement().satisfies(report ->
                    assertThat(report.writeResult().commitMetadata()).isEmpty());
        }
    }

    private static TaskInfo task() {
        var request = ActualNativeTaskFixture.valuesTaskRequest(false).toBuilder()
                .setTaskKind(TaskKind.TASK_KIND_WRITE);
        request.getExecutionOptionsBuilder().setWrite(WriteTaskOptions.newBuilder()
                .setTargetTable("lake.default.items").setWriteMode("INSERT"));
        var canonical = request.build();
        var info = new TaskInfo("worker-local", SubmitTaskRequest.from(canonical), Instant.now());
        info.setExecutorHandle(7);
        var receipt = TaskReport.newBuilder().setAttempt(canonical.getAttempt())
                .setState(TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .setNativeTaskStats(NativeTaskStats.newBuilder().setRowsWritten(1)).build();
        info.stageExecutorReleaseReceipt(receipt.toByteArray());
        return info;
    }

    private static void release(NativeWriteExecutor writer, TaskInfo info) {
        var releaser = new TaskResourceReleaser(null, null, ignored -> {});
        releaser.releaseAllResources(info, info.taskId(),
                () -> TaskLifecycleManager.releaseWriteResources(writer, info, info.taskId()));
    }

    private static final class ReleasingCatalog implements CatalogResourceResolver {
        private boolean released;
        private boolean failRelease;

        @Override public CatalogResources resolve(String taskId) { throw new UnsupportedOperationException(); }
        @Override public void bindTask(String taskId, TaskRequest request) { throw new UnsupportedOperationException(); }
        @Override public void releaseTask(String taskId) {
            if (failRelease) throw new IllegalStateException("connector release unavailable");
            released = true;
        }
    }
}
