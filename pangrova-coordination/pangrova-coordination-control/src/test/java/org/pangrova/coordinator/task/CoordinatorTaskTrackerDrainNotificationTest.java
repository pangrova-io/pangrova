package org.pangrova.coordinator.task;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.CanonicalTaskRequestTestFixture;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual tracker/listener ownership contracts; generated receipts are not Native execution evidence. */
class CoordinatorTaskTrackerDrainNotificationTest {
    @Test
    void completingAWaiterViewCannotSettleTheTrackedWorkerDrain() {
        var drain = new CoordinatorTaskTracker.RealtimeInitialWriteDrain(1000);
        var observer = drain.completion();
        drain.completion().complete(null);
        assertThat(observer).isNotDone();
        drain.abandon(new IllegalStateException("query closed"));
        assertThat(observer).isCompletedExceptionally();
    }

    @Test
    void acceptedPublicationActuallyNotifiesBeforeReleasingItsScope() {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var receipt = receipt(request);
        var report = projection(request, receipt);
        var calls = new AtomicInteger();
        tracker.addExecutionDrainListener(delivered -> {
            assertThat(delivered).isEqualTo(receipt);
            assertThat(tracker.acknowledgesExecutionDrain(report)).isFalse();
            assertThatThrownBy(() -> tracker.requireQueryExecutionDrained("query"))
                    .hasMessageContaining("operations have not exited");
            calls.incrementAndGet();
        });

        try (var publication = tracker.enterReportPublication(request, report, false)) {
            tracker.recordExecutionDrain(request, receipt);
            assertThat(tracker.finishedPublicationComplete(receipt)).isFalse();
            publication.accepted();
            assertThat(calls).hasValue(0);
            assertThat(tracker.acknowledgesExecutionDrain(report)).isFalse();
            assertThat(tracker.finishedPublicationComplete(receipt)).isFalse();
        }

        assertThat(calls).hasValue(1);
        assertThat(tracker.acknowledgesExecutionDrain(report)).isTrue();
        assertThat(tracker.finishedPublicationComplete(receipt)).isTrue();
        assertThat(tracker.finishedPublicationComplete(receipt.toBuilder().setCoverage(
                org.pangrova.protocol.v2.CoverageReport.newBuilder().setExpectedWorkUnits(1).build()).build()))
                .isFalse();
        tracker.requireQueryExecutionDrained("query");
        tracker.retireQueryIssuance("query");
        assertThat(tracker.getTaskRequest("task")).isNull();
        assertThat(tracker.executionDrainReceipt("task")).contains(receipt);
    }

    @Test
    void compactSealFirstRequiresTheSameAcceptedTerminalPublication() {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var compact = receipt(request);
        var full = compact.toBuilder().setCoverage(
                org.pangrova.protocol.v2.CoverageReport.newBuilder().setExpectedWorkUnits(1)).build();
        var report = projection(request, full);
        var reject = new AtomicBoolean(true);
        tracker.addExecutionDrainListener(delivered -> {
            assertThat(delivered).isEqualTo(compact);
            if (reject.get()) {
                throw new IllegalStateException("terminal publication observer failed");
            }
        });
        assertThatThrownBy(() -> tracker.recordExecutionDrain(request, compact))
                .hasMessageContaining("terminal publication observer failed");
        assertThat(tracker.finishedPublicationComplete(compact)).isFalse();

        var publication = tracker.enterReportPublication(request, report, false);
        tracker.recordExecutionDrain(request, full);
        publication.accepted();
        assertThat(tracker.finishedPublicationComplete(compact)).isFalse();
        assertThatThrownBy(publication::close).hasMessageContaining("terminal publication observer failed");
        assertThat(tracker.finishedPublicationComplete(compact)).isFalse();
        assertThat(tracker.acknowledgesExecutionDrain(report)).isFalse();

        reject.set(false);
        try (var retry = tracker.enterReportPublication(request, report, false)) {
            assertThat(retry.publicationCompleted()).isTrue();
        }
        assertThat(tracker.executionDrainReceipt("task")).contains(compact);
        assertThat(tracker.finishedPublicationComplete(compact)).isTrue();
        assertThat(tracker.finishedPublicationComplete(full)).isFalse();
        assertThat(tracker.acknowledgesExecutionDrain(report)).isTrue();
        assertThat(tracker.acknowledgesExecutionDrain(projection(request, full.toBuilder()
                .clearCoverage().build()))).isFalse();
        tracker.requireQueryExecutionDrained("query");
    }

    @Test
    void successfulCompactSealDoesNotReplayItsCompletedObserverWhenFullReportArrives() {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var compact = receipt(request);
        var full = compact.toBuilder().setCoverage(
                org.pangrova.protocol.v2.CoverageReport.newBuilder().setExpectedWorkUnits(1)).build();
        var report = projection(request, full);
        var calls = new AtomicInteger();
        tracker.addExecutionDrainListener(delivered -> {
            assertThat(delivered).isEqualTo(compact);
            calls.incrementAndGet();
        });
        tracker.recordExecutionDrain(request, compact);
        assertThat(tracker.finishedPublicationComplete(compact)).isFalse();
        assertThat(calls).hasValue(1);
        try (var publication = tracker.enterReportPublication(request, report, false)) {
            tracker.recordExecutionDrain(request, full);
            publication.accepted();
        }
        assertThat(tracker.finishedPublicationComplete(compact)).isTrue();
        assertThat(tracker.acknowledgesExecutionDrain(report)).isTrue();
        assertThat(calls).hasValue(1);
    }

    @Test
    void rejectedDirectObserverRetainsCleanupUntilTheExactFactIsAccepted() {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var receipt = receipt(request);
        var calls = new AtomicInteger();
        tracker.addExecutionDrainListener(delivered -> {
            assertThat(delivered).isEqualTo(receipt);
            if (calls.incrementAndGet() == 1) throw new IllegalStateException("observer pending");
        });
        assertThatThrownBy(() -> tracker.recordExecutionDrain(request, receipt))
                .hasMessageContaining("observer pending");
        assertThat(tracker.executionDrainReceipt("task")).contains(receipt);
        assertThatThrownBy(() -> tracker.requireQueryExecutionDrained("query"))
                .hasMessageContaining("publication");
        assertThat(tracker.retryRetainedExecutionDrain("task", "unrelated")).isFalse();
        assertThat(tracker.retryRetainedExecutionDrain("task", "query")).isTrue();
        assertThat(tracker.retryRetainedExecutionDrain("task", "query")).isTrue();
        assertThat(calls).hasValue(2);
        tracker.requireQueryExecutionDrained("query");
    }

    @Test
    void fullPublicationBindsTheSemanticDrainAcrossValidProtobufWireOrder() throws Exception {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var full = receipt(request).toBuilder().setCoverage(
                org.pangrova.protocol.v2.CoverageReport.newBuilder().setExpectedWorkUnits(1)).build();
        // Protobuf permits fields in any order. Native's original bytes are retained
        // for exact HTTP replay, but the Java message's serialization can differ.
        var bytes = new java.io.ByteArrayOutputStream();
        var wire = com.google.protobuf.CodedOutputStream.newInstance(bytes);
        wire.writeMessage(TaskReport.COVERAGE_FIELD_NUMBER, full.getCoverage());
        wire.writeEnum(TaskReport.EXECUTION_DRAIN_STATE_FIELD_NUMBER, full.getExecutionDrainStateValue());
        wire.writeEnum(TaskReport.REPORT_ORIGIN_FIELD_NUMBER, full.getReportOriginValue());
        wire.writeEnum(TaskReport.STATE_FIELD_NUMBER, full.getStateValue());
        wire.writeMessage(TaskReport.ATTEMPT_FIELD_NUMBER, full.getAttempt());
        wire.flush();
        byte[] original = bytes.toByteArray();
        assertThat(TaskReport.parseFrom(original)).isEqualTo(full);
        assertThat(original).isNotEqualTo(full.toByteArray());
        var report = new TaskStatusReport("task", "query", 0, 0, "READ", "worker", "FINISHED",
                null, null, null, 1L, 1000L, null, null,
                TaskAttemptDescriptor.from(request.taskRequest().getAttempt()), original);

        try (var publication = tracker.enterReportPublication(request, report, false)) {
            tracker.recordExecutionDrain(request, report.canonicalStatus());
            publication.accepted();
        }
        assertThat(tracker.finishedPublicationComplete(full)).isTrue();
        assertThat(tracker.acknowledgesReportPublication(report)).isTrue();
        assertThat(tracker.acknowledgesReportPublication(projection(request, full))).isFalse();
        assertThat(tracker.acknowledgesExecutionDrain(report)).isTrue();
    }

    @Test
    void resourceOnlyCompletionIsNotAWinningFinishedPublication() {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var receipt = receipt(request);
        var report = projection(request, receipt);
        try (var publication = tracker.enterReportPublication(request, report, true)) {
            tracker.recordExecutionDrain(request, receipt);
            publication.accepted();
        }
        assertThat(tracker.finishedPublicationComplete(receipt)).isFalse();
        assertThat(tracker.acknowledgesExecutionDrain(report)).isTrue();
    }

    @Test
    void rejectedListenerRetainsTheFactAndRetriesTheWholeIdempotentFanout() {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var receipt = receipt(request);
        var report = projection(request, receipt);
        var reject = new AtomicBoolean(true);
        var rejectingCalls = new AtomicInteger();
        var successfulCalls = new AtomicInteger();
        var rejection = new IllegalStateException("drain observer rejected");
        tracker.addExecutionDrainListener(delivered -> {
            assertThat(delivered).isEqualTo(receipt);
            rejectingCalls.incrementAndGet();
            if (reject.get()) throw rejection;
        });
        tracker.addExecutionDrainListener(delivered -> {
            assertThat(delivered).isEqualTo(receipt);
            successfulCalls.incrementAndGet();
        });
        var publication = tracker.enterReportPublication(request, report, false);
        tracker.recordExecutionDrain(request, receipt);
        publication.accepted();

        assertThatThrownBy(publication::close).isSameAs(rejection);
        assertThat(rejectingCalls).hasValue(1);
        assertThat(successfulCalls).hasValue(1);
        assertThat(tracker.acknowledgesExecutionDrain(report)).isFalse();
        assertThat(tracker.hasPendingReportPublication(report)).isTrue();
        var differentFact = new TaskStatusReport("task", "query", 0, 0, "READ", "worker", "FINISHED",
                null, null, null, 1L, 1001L, null, null,
                TaskAttemptDescriptor.from(request.taskRequest().getAttempt()), receipt.toByteArray());
        assertThat(tracker.hasPendingReportPublication(differentFact)).isFalse();
        assertThat(tracker.getTaskRequest("task")).isEqualTo(request);
        assertThatThrownBy(() -> tracker.retireQueryIssuance("query"))
                .hasMessageContaining("publication");

        reject.set(false);
        try (var retry = tracker.enterReportPublication(request, report, false)) {
            assertThat(retry.publicationCompleted()).isTrue();
            assertThat(retry.report()).isSameAs(report);
        }

        // No per-listener success journal exists: successful listeners must tolerate exact-fact replay.
        assertThat(rejectingCalls).hasValue(2);
        assertThat(successfulCalls).hasValue(2);
        assertThat(tracker.acknowledgesExecutionDrain(report)).isTrue();
        assertThat(tracker.hasPendingReportPublication(report)).isFalse();
        tracker.requireQueryExecutionDrained("query");
    }

    @Test
    void concurrentPublicationExitCannotReplayASuccessfulInFlightNotification() throws Exception {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var receipt = receipt(request);
        var report = projection(request, receipt);
        var calls = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var exited = new CountDownLatch(1);
        tracker.addExecutionDrainListener(delivered -> {
            assertThat(delivered).isEqualTo(receipt);
            calls.incrementAndGet();
            entered.countDown();
            try {
                await(release);
            } finally {
                exited.countDown();
            }
        });
        var first = tracker.enterReportPublication(request, report, false);
        tracker.recordExecutionDrain(request, receipt);
        first.accepted();
        var closing = new FutureTask<Void>(() -> {
            first.close();
            return null;
        });
        var thread = new Thread(closing, "task-drain-notification");
        TaskReportPublication concurrent = null;
        thread.start();
        try {
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            concurrent = tracker.enterReportPublication(request, report, false);
            assertThat(concurrent.publicationCompleted()).isTrue();
            concurrent.accepted();
            assertThat(tracker.acknowledgesExecutionDrain(report)).isFalse();
            assertThatThrownBy(() -> tracker.requireQueryExecutionDrained("query"))
                    .hasMessageContaining("operations have not exited");
            release.countDown();
            closing.get(5, TimeUnit.SECONDS);
            assertThat(exited.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(tracker.acknowledgesExecutionDrain(report)).isFalse();
            concurrent.close();
            assertThat(calls).hasValue(1);
            assertThat(tracker.acknowledgesExecutionDrain(report)).isTrue();
            tracker.requireQueryExecutionDrained("query");
        } finally {
            release.countDown();
            thread.join(5000);
            assertThat(thread.isAlive()).isFalse();
            if (concurrent != null) concurrent.close();
            first.close();
        }
    }

    @Test
    void reentrantPublicationReceiptCaptureDoesNotRecursivelyNotify() {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var receipt = receipt(request);
        var report = projection(request, receipt);
        var calls = new AtomicInteger();
        tracker.addExecutionDrainListener(delivered -> {
            assertThat(delivered).isEqualTo(receipt);
            // The guard gives a useful assertion instead of stack overflow if reentry wrongly republishes.
            assertThat(calls.incrementAndGet()).isEqualTo(1);
            tracker.recordExecutionDrain(request, delivered);
        });

        try (var publication = tracker.enterReportPublication(request, report, false)) {
            tracker.recordExecutionDrain(request, receipt);
            publication.accepted();
        }
        assertThat(calls).hasValue(1);
        assertThat(tracker.acknowledgesExecutionDrain(report)).isTrue();
    }

    @Test
    void completedRunningPublicationDoesNotBlockALaterDirectCancellationReceipt() {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var receipt = receipt(request);
        var calls = new AtomicInteger();
        tracker.addExecutionDrainListener(delivered -> {
            assertThat(delivered).isEqualTo(receipt);
            calls.incrementAndGet();
        });
        var running = TaskReport.newBuilder().setAttempt(request.taskRequest().getAttempt())
                .setState(TaskState.TASK_STATE_RUNNING).setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE).build();
        var report = new TaskStatusReport("task", "query", 0, 0, "READ", "worker", "RUNNING",
                null, null, null, 1L, 1000L, null, null,
                TaskAttemptDescriptor.from(request.taskRequest().getAttempt()), running.toByteArray());
        try (var publication = tracker.enterReportPublication(request, report, false)) {
            publication.accepted();
        }
        assertThat(calls).hasValue(0);
        assertThat(tracker.acknowledgesReportPublication(report)).isTrue();

        tracker.recordExecutionDrain(request, receipt);

        assertThat(calls).hasValue(1);
        tracker.requireQueryExecutionDrained("query");
    }

    @Test
    void receiptWithoutAcceptedPublicationDoesNotNotifyOrRetire() {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var receipt = receipt(request);
        var report = projection(request, receipt);
        var calls = new AtomicInteger();
        tracker.addExecutionDrainListener(delivered -> {
            assertThat(delivered).isEqualTo(receipt);
            calls.incrementAndGet();
        });
        try (var publication = tracker.enterReportPublication(request, report, false)) {
            assertThat(publication.publicationCompleted()).isFalse();
            tracker.recordExecutionDrain(request, receipt);
        }
        assertThat(calls).hasValue(0);
        assertThat(tracker.acknowledgesExecutionDrain(report)).isFalse();
        assertThatThrownBy(() -> tracker.retireQueryIssuance("query")).hasMessageContaining("publication");
        try (var retry = tracker.enterReportPublication(request, report, false)) {
            assertThat(retry.publicationCompleted()).isFalse();
            retry.accepted();
        }
        assertThat(calls).hasValue(1);
    }

    @Test
    void recordedRetirementIsAtomicButCallerSuppliedReceiptRemainsExact() {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var retained = receipt(request);
        tracker.recordExecutionDrain(request, retained);
        var altered = retained.toBuilder().setCoverage(
                org.pangrova.protocol.v2.CoverageReport.newBuilder()
                        .setExpectedWorkUnits(1).build()).build();

        assertThatThrownBy(() -> tracker.unregisterDrainedTask(altered))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Execution drain receipt changed");
        assertThat(tracker.unregisterRecordedDrainedTask("task")).isTrue();
        assertThat(tracker.unregisterRecordedDrainedTask("task")).isTrue();
    }

    private static SubmitTaskRequest issue(CoordinatorTaskTracker tracker) {
        var request = CanonicalTaskRequestTestFixture.request("task", "query", 0, 0,
                TaskKind.TASK_KIND_READ, new byte[]{1});
        tracker.openQueryIssuance("query");
        tracker.registerTask("query", "task");
        tracker.registerTaskRequest("task", request);
        tracker.bindDispatchTarget(request, TestWorkerInfoBuilder.active("worker", "original-host", 8001, 8002));
        tracker.enterTaskDispatch(request);
        tracker.sealQueryIssuance("query");
        return request;
    }

    private static TaskReport receipt(SubmitTaskRequest request) {
        return TaskReport.newBuilder().setAttempt(request.taskRequest().getAttempt())
                .setState(TaskState.TASK_STATE_FINISHED).setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
    }

    private static TaskStatusReport projection(SubmitTaskRequest request, TaskReport receipt) {
        return new TaskStatusReport("task", "query", 0, 0, "READ", "worker", "FINISHED",
                null, null, null, 1L, 1000L, null, null,
                TaskAttemptDescriptor.from(request.taskRequest().getAttempt()), receipt.toByteArray());
    }

    private static void await(CountDownLatch latch) {
        try {
            assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while holding the actual notification callback", interrupted);
        }
    }
}
