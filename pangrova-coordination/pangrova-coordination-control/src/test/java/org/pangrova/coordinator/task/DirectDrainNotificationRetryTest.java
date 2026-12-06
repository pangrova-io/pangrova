package org.pangrova.coordinator.task;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.CanonicalTaskRequestTestFixture;
import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual local issuance, cancellation retry and observer state; the receipt is a protocol fixture. */
class DirectDrainNotificationRetryTest {
    @Test
    void durableObserverFailureRetriesExactDirectReceiptWithoutReissuingRemoteCancel() {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var receipt = receipt(request);
        var sends = new AtomicInteger();
        var failingCalls = new AtomicInteger();
        var successfulCalls = new AtomicInteger();
        var unavailable = new AtomicBoolean(true);
        tracker.addExecutionDrainListener(delivered -> {
            assertThat(delivered).isEqualTo(receipt);
            failingCalls.incrementAndGet();
            if (unavailable.get()) throw new IllegalStateException("Transient Training Dataset store failure");
        });
        tracker.addExecutionDrainListener(delivered -> {
            assertThat(delivered).isEqualTo(receipt);
            successfulCalls.incrementAndGet();
        });
        TaskDispatcher transport = new TaskDispatcher() {
            @Override public DispatchResult dispatch(SubmitTaskRequest ignored, WorkerInfo worker) {
                throw new AssertionError("Cancellation retry must not dispatch another task");
            }
            @Override public SchedulerCancelResult cancelTask(SubmitTaskRequest issued, String host, int port) {
                assertThat(issued).isEqualTo(request);
                sends.incrementAndGet();
                return SchedulerCancelResult.drained(receipt);
            }
        };
        var retrier = new TaskCancelRetrier(transport, tracker);
        retrier.cancelWithRetry("query", "task", "worker-host", 8001);
        assertThat(retrier.pendingCount()).isOne();
        assertThat(tracker.executionDrainReceipt("task")).contains(receipt);
        assertThat(tracker.tryClaimQueryCleanup("query")).isFalse();
        assertThatThrownBy(() -> tracker.retireQueryIssuance("query")).hasMessageContaining("publication");
        assertThat(failingCalls).hasValue(1);
        assertThat(successfulCalls).hasValue(1);

        // Retiring task-local tracking may compact the receipt; observer ownership
        // and the exact original receipt must survive independently.
        tracker.unregisterDrainedTask(receipt);
        assertThat(tracker.tryClaimQueryCleanup("query")).isFalse();

        // Repeated outage must not clear observer ownership or issue another network request.
        assertThat(retrier.retryPendingCancels()).isZero();
        assertThat(retrier.pendingCount()).isOne();
        assertThat(sends).hasValue(1);
        unavailable.set(false);
        assertThat(retrier.retryPendingCancels()).isOne();
        assertThat(retrier.pendingCount()).isZero();
        assertThat(sends).hasValue(1);
        assertThat(failingCalls).hasValue(3);
        assertThat(successfulCalls).hasValue(3);
        tracker.requireQueryExecutionDrained("query");
        tracker.retireQueryIssuance("query");
        assertThat(tracker.getTaskRequest("task")).isNull();
        assertThat(tracker.executionDrainReceipt("task")).contains(receipt);
    }

    @Test
    void concurrentAndReentrantDirectCallbacksDoNotDuplicateTheNotification() throws Exception {
        var tracker = new CoordinatorTaskTracker();
        var request = issue(tracker);
        var receipt = receipt(request);
        var calls = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        tracker.addExecutionDrainListener(delivered -> {
            assertThat(calls.incrementAndGet()).isOne();
            tracker.recordExecutionDrain(request, delivered); // reentry never recurses
            entered.countDown();
            try {
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        });
        var publishing = new FutureTask<Void>(() -> {
            tracker.recordExecutionDrain(request, receipt);
            return null;
        });
        var thread = new Thread(publishing, "direct-drain-observer");
        thread.start();
        try {
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(tracker.retryRetainedExecutionDrain("task", "query")).isFalse();
            assertThat(tracker.retryRetainedExecutionDrain("task", "another-query")).isFalse();
            assertThat(tracker.tryClaimQueryCleanup("query")).isFalse();
            assertThat(calls).hasValue(1);
        } finally {
            release.countDown();
            publishing.get(5, TimeUnit.SECONDS);
            thread.join(5000);
        }
        assertThat(tracker.retryRetainedExecutionDrain("task", "query")).isTrue();
        assertThat(calls).hasValue(1);
        tracker.requireQueryExecutionDrained("query");
    }

    private static SubmitTaskRequest issue(CoordinatorTaskTracker tracker) {
        var request = CanonicalTaskRequestTestFixture.request("task", "query", 0, 0,
                TaskKind.TASK_KIND_READ, new byte[]{1});
        tracker.openQueryIssuance("query");
        tracker.registerTask("query", "task");
        tracker.registerTaskRequest("task", request);
        // A prepared canonical request can receive an exact closed-admission
        // receipt without a Native owner or a fabricated Worker catalogue.
        // The hosted HTTP test separately exercises real Worker cancellation.
        tracker.sealQueryIssuance("query");
        return request;
    }

    private static TaskReport receipt(SubmitTaskRequest request) {
        return TaskReport.newBuilder().setAttempt(request.taskRequest().getAttempt())
                .setState(TaskState.TASK_STATE_CANCELLED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_RECONCILED)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER)
                .setError(org.pangrova.protocol.v2.ExecutionError.newBuilder()
                        .setErrorClass(org.pangrova.protocol.v2.ErrorClass.ERROR_CLASS_CANCELLED)
                        .setCode("TASK_ADMISSION_CLOSED")
                        .setMessage("Worker admission closed without Native ownership")
                        .setFailedComponent("worker-admission")).build();
    }
}
