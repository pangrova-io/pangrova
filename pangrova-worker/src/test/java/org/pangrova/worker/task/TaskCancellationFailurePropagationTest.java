package org.pangrova.worker.task;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
/** Actual Native owner retirement must never acknowledge a failed cancel as successful. */
@Tag("native-required")
@ResourceLock(ActualNativeTaskFixture.RUNTIME_LOCK)
class TaskCancellationFailurePropagationTest {
    @Test
    void exactSealRemainsPendingWhileActualReleaseJoinsAnEnteredJniOperation() throws Exception {
        try (var runtime = new ActualNativeTaskFixture();
             var tasks = new ActualTaskManagerFixture(runtime, "actual-seal-retiring-owner")) {
            var request = runtime.valuesRequest(false);
            var info = tasks.preparePending(request);
            var manager = tasks.manager();
            var seal = org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(request);
            var release = new java.util.concurrent.FutureTask<Void>(() -> {
                manager.releaseTaskExecutor(info.taskId());
                return null;
            });
            var thread = new Thread(release, "exact-task-release");
            try (var entered = new org.pangrova.worker.execution.ActualNativeHandleLease(
                    runtime.executor(), info.executorHandle())) {
                thread.start();
                org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(10))
                        .until(() -> entered.blocks(thread));
                // Only the exact manager-owned release explains the rejected JNI operation.
                assertThatThrownBy(() -> manager.cancelTask(info.taskId()))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("admission is sealed");
                assertThat(manager.sealAdmission(seal)).isEmpty();
                assertThat(release.isDone()).isFalse();
                assertThat(info.resourcesReleased()).isFalse();
            }
            release.get(10, java.util.concurrent.TimeUnit.SECONDS);
            var receipt = manager.sealAdmission(seal).orElseThrow();
            assertThat(receipt.getAttempt()).isEqualTo(request.getAttempt());
            assertThat(receipt.getExecutionDrainState()).isEqualTo(org.pangrova.protocol.v2.ExecutionDrainState
                    .EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED);
            assertThat(manager.sealAdmission(seal)).contains(receipt);
            assertThat(info.resourcesReleased()).isTrue();
        }
    }

    @Test
    void exactSealCannotSuppressAnIndependentlyRemovedNativeHandle() throws Exception {
        try (var runtime = new ActualNativeTaskFixture();
             var tasks = new ActualTaskManagerFixture(runtime, "actual-seal-unowned-handle")) {
            var request = runtime.valuesRequest(false);
            var info = tasks.preparePending(request);
            var manager = tasks.manager();
            var seal = org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(request);
            byte[] actual = runtime.executor().releaseTask(info.executorHandle()).orElseThrow();
            try {
                assertThatThrownBy(() -> manager.sealAdmission(seal))
                        .isInstanceOf(org.pangrova.worker.exception.NativeOperationRetiredException.class);
                assertThat(info.resourcesReleased()).isFalse();
            } finally {
                // Only the test retired this executor. Reconcile its actual JNI receipt, not an absence.
                info.stageExecutorReleaseReceipt(actual);
                manager.releaseTaskExecutor(info.taskId());
            }
            assertThat(manager.sealAdmission(seal)).isPresent();
        }
    }

    @Test
    void retiredActualNativeOwnerDoesNotAcknowledgeSuccessfulCancellation() throws Exception {
        try (var runtime = new ActualNativeTaskFixture();
             var tasks = new ActualTaskManagerFixture(runtime, "actual-cancel-retired-owner")) {
            var request = runtime.valuesRequest(false);
            var submitted = org.pangrova.protocol.rest.task.SubmitTaskRequest.from(request);
            var info = new TaskInfo(request.getAttempt().getTaskId(), submitted, java.time.Instant.now());
            info.beginNativeCreation();
            long handle = runtime.createPending(request);
            info.setExecutorHandle(handle);
            byte[] actualReceipt = runtime.executor().releaseTask(handle).orElseThrow();
            assertThat(org.pangrova.protocol.v2.TaskReport.parseFrom(actualReceipt).getAttempt())
                    .isEqualTo(request.getAttempt());
            // The real Native receipt proves retirement; this exact stale handle must fail
            // cancellation. Existing full-manager tests separately retain every FSM/join oracle.
            var manager = tasks.manager();
            var cancellation = new QueryCancellationPropagator(manager);
            manager.setCancellationPropagator(cancellation);
            manager.tasks.register(info);
            manager.transition(info.taskId(), org.pangrova.worker.enums.TaskState.INITIALIZING);
            cancellation.registerTask(info.queryId(), info.taskId());
            cancellation.registerTask(info.queryId(), info.taskId());
            cancellation.registerTask(info.queryId(), "confirmed-absent");

            // An invalid retired handle must not lose the retryable index, or mask the
            // independently confirmed absence of a different task during fan-out.
            try {
                for (int attempt = 0; attempt < 2; attempt++) {
                    assertThatThrownBy(() -> cancellation.cancelQuery(info.queryId()))
                            .isInstanceOf(RuntimeException.class);
                    assertThat(cancellation.taskCountForQuery(info.queryId())).isOne();
                }
            } finally {
                // The test itself retired this handle and holds its exact terminal receipt above.
                assertThat(manager.tasks.remove(info)).isTrue();
                cancellation.deregisterTask(info.queryId(), info.taskId());
            }
            assertThat(runtime.arbitrator().getUsedMemory()).isZero();
            assertThat(runtime.nodePool().getUsedBytes()).isZero();
        }
    }

}
