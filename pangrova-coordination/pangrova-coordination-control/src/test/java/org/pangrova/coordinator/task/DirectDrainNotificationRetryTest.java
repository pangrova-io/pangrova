package org.pangrova.coordinator.task;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.CanonicalTaskRequestTestFixture;
import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.protocol.constants.TerminalReportDeliveryPolicy;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskExecutionOptions;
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

    @Test
    void completedDirectReadRetirementRemovesOnlyItsQueuedReleaseBeforeNormalAckExpiry() {
        var clock = new AtomicLong(1_000);
        var tracker = new CoordinatorTaskTracker(new TaskIdentityRegistry(clock::get));
        var worker = TestWorkerInfoBuilder.active("original-worker", "localhost", 8001, 8002);
        var sends = new AtomicInteger();
        TaskDispatcher transport = new TaskDispatcher() {
            @Override public DispatchResult dispatch(SubmitTaskRequest issued, WorkerInfo target) {
                throw new AssertionError("Retiring a finished read must not dispatch another task");
            }

            @Override public SchedulerCancelResult cancelTask(SubmitTaskRequest issued, String host, int port) {
                assertThat(issued.taskRequest().getAttempt().getTaskId()).isEqualTo("generic-task");
                sends.incrementAndGet();
                return SchedulerCancelResult.pending();
            }
        };
        var retrier = new TaskCancelRetrier(transport, tracker);
        var direct = prepare(tracker, transport, worker, "direct-page", true);
        var generic = prepare(tracker, transport, worker, "generic-task", false);
        retrier.requestDirectReadRelease(direct, worker);
        retrier.cancelWithRetry("read-query", "generic-task", worker.host(), worker.httpPort());
        assertThat(retrier.pendingTaskIds()).containsExactlyInAnyOrder("direct-page", "generic-task");

        tracker.sealQueryIssuance("read-query");
        assertThatThrownBy(() -> tracker.retireQueryIssuance("read-query"))
                .hasMessageContaining("lacks its exact execution drain receipt");
        assertThat(retrier.pendingTaskIds()).contains("direct-page");

        tracker.recordExecutionDrain(direct, nativeReleased(direct));
        tracker.recordExecutionDrain(generic, nativeReleased(generic));
        assertThat(retrier.pendingTaskIds()).contains("direct-page");
        tracker.retireQueryIssuance("read-query");
        assertThat(tracker.executionDrainReceipt("direct-page")).isPresent();
        assertThat(retrier.pendingTaskIds()).containsExactly("generic-task");
        assertThat(retrier.retryPendingCancels()).isOne();
        assertThat(sends).hasValue(1);

        clock.addAndGet(TerminalReportDeliveryPolicy.ACK_RETENTION.toNanos());
        tracker.openQueryIssuance("unrelated-next-query");
        assertThat(tracker.getTaskRequest("direct-page")).isNull();
        assertThat(tracker.executionDrainReceipt("direct-page")).isEmpty();
        retrier.requestDirectReadRelease(direct, worker);
        assertThat(retrier.retryPendingCancels()).isZero();
        assertThat(retrier.pendingCount()).isZero();
        assertThat(sends).hasValue(1);
    }

    @Test
    void originalMetadataOperationOrdersAnEnqueueAgainstSuccessfulRetirement() throws Exception {
        var lookedUp = new CountDownLatch(1);
        var continueEnqueue = new CountDownLatch(1);
        var lookups = new AtomicInteger();
        var tracker = new CoordinatorTaskTracker() {
            @Override public boolean retainsDirectReadResult(SubmitTaskRequest issued, WorkerInfo worker) {
                boolean retained = super.retainsDirectReadResult(issued, worker);
                if (lookups.incrementAndGet() == 2) {
                    lookedUp.countDown();
                    try {
                        if (!continueEnqueue.await(5, TimeUnit.SECONDS)) {
                            throw new AssertionError("Normal observed result was not allowed to enqueue");
                        }
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(failure);
                    }
                }
                return retained;
            }
        };
        TaskDispatcher transport = (issued, worker) -> {
            throw new AssertionError("Enqueue and retirement use only local state");
        };
        var worker = TestWorkerInfoBuilder.active("original-worker", "localhost", 8001, 8002);
        var direct = prepare(tracker, transport, worker, "direct-page", true);
        var retrier = new TaskCancelRetrier(transport, tracker);
        var enqueue = new FutureTask<Void>(() -> {
            retrier.requestDirectReadRelease(direct, worker);
            return null;
        });
        var thread = new Thread(enqueue, "dataset-result-release");
        thread.start();
        try {
            assertThat(lookedUp.await(5, TimeUnit.SECONDS)).isTrue();
            tracker.sealQueryIssuance("read-query");
            tracker.recordExecutionDrain(direct, nativeReleased(direct));
            assertThatThrownBy(() -> tracker.retireQueryIssuance("read-query"))
                    .hasMessageContaining("operations have not exited");
        } finally {
            continueEnqueue.countDown();
            enqueue.get(5, TimeUnit.SECONDS);
            thread.join(5000);
        }
        assertThat(retrier.pendingTaskIds()).containsExactly("direct-page");
        tracker.retireQueryIssuance("read-query");
        assertThat(retrier.pendingCount()).isZero();
    }

    @Test
    void keyedDirectRetirementLeavesManyUnrelatedAndOrdinaryPendingCancelsIntact() {
        var tracker = new CoordinatorTaskTracker();
        var worker = TestWorkerInfoBuilder.active("original-worker", "localhost", 8001, 8002);
        var sends = new AtomicInteger();
        TaskDispatcher transport = new TaskDispatcher() {
            @Override public DispatchResult dispatch(SubmitTaskRequest issued, WorkerInfo target) {
                throw new AssertionError("Retirement must not create a task");
            }

            @Override public SchedulerCancelResult cancelTask(SubmitTaskRequest issued, String host, int port) {
                sends.incrementAndGet();
                return SchedulerCancelResult.pending();
            }
        };
        var retrier = new TaskCancelRetrier(transport, tracker);
        var genericTasks = new java.util.HashSet<String>();
        for (int i = 0; i < 128; i++) {
            var query = "ordinary-query-" + i;
            var task = "ordinary-task-" + i;
            prepare(tracker, transport, worker, query, task, false);
            retrier.cancelWithRetry(query, task, worker.host(), worker.httpPort());
            genericTasks.add(task);
        }

        var ordinary = prepare(tracker, transport, worker, "other-query", "ordinary-retiring", false);
        retrier.cancelWithRetry("other-query", "ordinary-retiring", worker.host(), worker.httpPort());
        genericTasks.add("ordinary-retiring");
        var direct = prepare(tracker, transport, worker, "direct-page", true);
        retrier.requestDirectReadRelease(direct, worker);
        assertThat(retrier.pendingTaskIds()).hasSize(genericTasks.size() + 1).contains("direct-page");
        assertThat(sends).hasValue(genericTasks.size());

        finishAndRetire(tracker, ordinary);
        assertThat(retrier.pendingTaskIds()).hasSize(genericTasks.size() + 1).contains("direct-page");
        finishAndRetire(tracker, direct);
        assertThat(retrier.pendingTaskIds()).containsExactlyInAnyOrderElementsOf(genericTasks);
        assertThat(sends).hasValue(genericTasks.size());
    }

    @Test
    void genericTakeoverPreservesItsOwnRetryOnTheSameExactTaskAfterRetirement() {
        var tracker = new CoordinatorTaskTracker();
        var worker = TestWorkerInfoBuilder.active("original-worker", "localhost", 8001, 8002);
        var sends = new AtomicInteger();
        TaskDispatcher transport = new TaskDispatcher() {
            @Override public DispatchResult dispatch(SubmitTaskRequest issued, WorkerInfo target) {
                throw new AssertionError("Cancellation is not task submission");
            }

            @Override public SchedulerCancelResult cancelTask(SubmitTaskRequest issued, String host, int port) {
                sends.incrementAndGet();
                return SchedulerCancelResult.pending();
            }
        };
        var retrier = new TaskCancelRetrier(transport, tracker);
        var direct = prepare(tracker, transport, worker, "direct-page", true);
        retrier.requestDirectReadRelease(direct, worker);
        retrier.cancelWithRetry("read-query", "direct-page", worker.host(), worker.httpPort());
        retrier.requestDirectReadRelease(direct, worker);
        finishAndRetire(tracker, direct);
        assertThat(retrier.pendingTaskIds()).containsExactly("direct-page");
        assertThat(sends).hasValue(1);
        assertThat(retrier.retryPendingCancels()).isOne();
        assertThat(retrier.pendingCount()).isZero();
        assertThat(sends).hasValue(1);
    }

    private static void finishAndRetire(CoordinatorTaskTracker tracker, SubmitTaskRequest request) {
        var queryId = request.taskRequest().getAttempt().getQueryOrJobId();
        tracker.sealQueryIssuance(queryId);
        tracker.recordExecutionDrain(request, nativeReleased(request));
        tracker.retireQueryIssuance(queryId);
    }

    private static SubmitTaskRequest prepare(CoordinatorTaskTracker tracker, TaskDispatcher transport,
            WorkerInfo worker, String taskId, boolean directResult) {
        return prepare(tracker, transport, worker, "read-query", taskId, directResult);
    }

    private static SubmitTaskRequest prepare(CoordinatorTaskTracker tracker, TaskDispatcher transport,
            WorkerInfo worker, String queryId, String taskId, boolean directResult) {
        var unbound = SubmitTaskRequest.from(CanonicalTaskRequestTestFixture.builder(taskId, queryId,
                        0, 0, TaskKind.TASK_KIND_READ, new byte[] {1})
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setDirectResultOutput(directResult))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant")
                        .setCpuSlots(1).setNativeMemoryBytes(1024)).build());
        var issued = transport.bindWorkerIdentity(unbound, worker);
        tracker.prepareTaskDispatch(issued, worker);
        tracker.enterTaskDispatch(issued);
        return issued;
    }

    private static TaskReport nativeReleased(SubmitTaskRequest request) {
        return TaskReport.newBuilder().setAttempt(request.taskRequest().getAttempt())
                .setState(TaskState.TASK_STATE_FINISHED).setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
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
