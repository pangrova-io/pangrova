package org.pangrova.coordinator.query.execution;

import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.CanonicalTaskRequestTestFixture;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.LanceDatasetSchemaProfile;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.OrdinaryDatasetFileIssuance;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.lifecycle.QueryStateMachine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RealtimeInitialWriteCompletionTest {
    private static final String PARENT = "original";
    private static final String TASK = "original-v1";
    private static final String WORKER = "original-worker";
    private static final long ADMITTED_DEADLINE = 2_000L;

    @Test
    void originalWriteSettlesAfterLastReportExitWithoutClosingParentOrOtherQueries() {
        var fixture = new Fixture();
        try (var parentHold = fixture.tracker.enterQueryOperation(PARENT)) {
            fixture.tracker.addExecutionDrainListener(receipt -> {
                assertThat(fixture.queue).isEmpty();
                assertThat(fixture.continuation).hasValue(0);
            });
            var receipt = fixture.receipt();
            try (var publication = fixture.tracker.enterReportPublication(
                    fixture.request, projection(fixture.request, receipt), false)) {
                fixture.tracker.recordExecutionDrain(fixture.request, receipt);
                var result = fixture.begin();
                assertThat(result).isNotDone();
                publication.accepted();
                assertThat(fixture.queue).isEmpty();
                assertThatThrownBy(() -> fixture.tracker.registerTask(PARENT, "unexpected second phase task"))
                        .hasMessageContaining("Worker issuance is sealed");
                fixture.tracker.openQueryIssuance("independent");
                fixture.tracker.registerTask("independent", "ordinary-task");
                assertThat(fixture.owner.isClosed()).isFalse();
                try (var operation = fixture.owner.enterOperation()) {
                    assertThat(fixture.queue).isEmpty();
                }
            }
            assertThat(fixture.queue).hasSize(1);
            assertThat(fixture.continuation).hasValue(0);
            fixture.queue.remove().run();
            assertThat(fixture.continuation).hasValue(1);
            assertThat(fixture.parent.getState()).isEqualTo(QueryState.RUNNING);
            assertThat(fixture.owner.isClosed()).isFalse();
            assertThat(fixture.result).isCompletedWithValue(fixture.issuedResult);
        }
    }

    @Test
    void cancellationClearsWaitingPhaseAndLaterDrainDoesNotRunControlContinuation() {
        var fixture = new Fixture();
        var result = fixture.begin();
        assertThat(result).isNotDone();
        assertThat(fixture.parent.tryTransition(QueryState.CANCELLED)).isTrue();
        assertThat(fixture.queue).hasSize(1);
        fixture.queue.remove().run();
        assertThatThrownBy(result::join).hasRootCauseMessage(
                "Original realtime CREATE terminated before its initial Worker drain");
        fixture.deliver();
        assertThat(fixture.queue).isEmpty();
        assertThat(fixture.continuation).hasValue(0);
    }

    @Test
    void originalDeadlineRemovesWaiterAndCompletionQueuedPastDeadlineCannotInitialize() {
        var missing = new Fixture();
        var missingResult = missing.begin();
        assertThat(missing.delay).hasValue(1_000L);
        missing.expire.run();
        missing.queue.remove().run();
        assertThatThrownBy(missingResult::join)
                .hasRootCauseMessage("Original realtime initial Worker drain exceeded its admitted deadline");
        missing.deliver();
        assertThat(missing.queue).isEmpty();
        assertThat(missing.continuation).hasValue(0);

        var delayed = new Fixture();
        delayed.deliver();
        var delayedResult = delayed.begin();
        assertThat(delayed.queue).hasSize(1);
        delayed.clock.set(ADMITTED_DEADLINE);
        delayed.queue.remove().run();
        assertThatThrownBy(delayedResult::join)
                .hasRootCauseMessage("Original realtime initial Worker drain exceeded its admitted deadline");
        assertThat(delayed.continuation).hasValue(0);
    }

    @Test
    void coordinatorCloseExitsPendingAndAlreadyQueuedContinuations() {
        var pending = new Fixture();
        var wait = pending.begin();
        pending.tracker.closeRealtimeInitialWrites();
        assertThat(pending.queue).hasSize(1);
        pending.queue.remove().run();
        assertThatThrownBy(wait::join).hasRootCauseMessage("Original realtime CREATE continuation is closed");
        pending.deliver();
        assertThat(pending.queue).isEmpty();

        var queued = new Fixture();
        queued.deliver();
        var ready = queued.begin();
        queued.tracker.closeRealtimeInitialWrites();
        assertThat(queued.queue).hasSize(1);
        queued.queue.remove().run();
        assertThatThrownBy(ready::join).hasRootCauseMessage("Original realtime CREATE continuation is closed");
        assertThat(queued.continuation).hasValue(0);
        queued.tracker.openQueryIssuance("ordinary");
        queued.tracker.registerTask("ordinary", "unrelated");
    }

    @Test
    void refusedOriginalExecutorAdmissionFailsWithoutKeepingAContinuation() {
        var fixture = new Fixture();
        var result = fixture.begin(command -> {
            throw new java.util.concurrent.RejectedExecutionException("original bounded executor full");
        });
        fixture.deliver();
        assertThatThrownBy(result::join).hasRootCauseMessage("original bounded executor full");
        fixture.tracker.closeRealtimeInitialWrites();
        assertThat(fixture.queue).isEmpty();
        assertThat(fixture.continuation).hasValue(0);
    }

    @Test
    void normalTrackerWithoutSealedOriginalCannotAdvanceThePhase() {
        var fixture = new Fixture();
        fixture.deliver();
        assertThat(fixture.queue).isEmpty();
        assertThat(fixture.continuation).hasValue(0);
        var ordinary = new CoordinatorTaskTracker();
        ordinary.openQueryIssuance("ordinary");
        ordinary.registerTask("ordinary", "read");
        var request = CanonicalTaskRequestTestFixture.request("read", "ordinary", 0, 0,
                TaskKind.TASK_KIND_READ, new byte[] {1});
        enter(ordinary, request, "read");
        assertThatThrownBy(() -> ordinary.sealRealtimeInitialWrite("ordinary", "read", WORKER))
                .hasMessageContaining("exact admitted Worker result");
        ordinary.registerTask("ordinary", "another ordinary task");
    }

    private static final class Fixture {
        final CoordinatorTaskTracker tracker = new CoordinatorTaskTracker();
        final org.pangrova.connector.api.query.ConnectorQueryAuthority owner = tracker.openQueryIssuance(PARENT);
        final QueryStateMachine parent = new QueryStateMachine();
        final DispatchResult issuedResult = new DispatchResult("worker-host", TASK, null, WORKER);
        final AtomicLong clock = new AtomicLong(1_000L);
        final AtomicLong delay = new AtomicLong();
        final AtomicInteger continuation = new AtomicInteger();
        final ArrayDeque<Runnable> queue = new ArrayDeque<>();
        final SubmitTaskRequest request;
        Runnable expire;
        CompletableFuture<DispatchResult> result;

        Fixture() {
            assertThat(parent.tryTransition(QueryState.PLANNING)).isTrue();
            assertThat(parent.tryTransition(QueryState.SCHEDULING)).isTrue();
            assertThat(parent.tryTransition(QueryState.RUNNING)).isTrue();
            parent.deferTerminalUntilControlPlaneResult();
            tracker.registerTask(PARENT, TASK);
            var output = LanceWriteBinding.newBuilder()
                    .setSchemaProfile(LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_REALTIME_EVENT)
                    .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE)
                    .setOrdinaryFile(OrdinaryDatasetFileIssuance.getDefaultInstance());
            request = SubmitTaskRequest.from(CanonicalTaskRequestTestFixture.builder(
                    TASK, PARENT, 0, 0, TaskKind.TASK_KIND_WRITE, new byte[] {1})
                    .setDeadlineEpochMs(ADMITTED_DEADLINE).setExecutionOptions(TaskExecutionOptions.newBuilder()
                        .setWrite(WriteTaskOptions.newBuilder()
                            .setOutputBinding(WriteOutputBinding.newBuilder().setLance(output)))).build());
            enter(tracker, request, TASK);
        }

        CompletableFuture<DispatchResult> begin() {
            return begin(queue::add);
        }

        CompletableFuture<DispatchResult> begin(java.util.concurrent.Executor executor) {
            assertThat(parent.signalNativeWriteCompletedForControlPlane()).isTrue();
            var drain = tracker.sealRealtimeInitialWrite(PARENT, TASK, WORKER);
            result = RealtimeInitialWriteCompletion.await(parent, issuedResult, drain, (future, ms, failure) -> {
                delay.set(ms);
                expire = () -> future.completeExceptionally(failure.get());
            }, clock::get, () -> {
                tracker.requireOpenRealtimeInitialWrites();
                continuation.incrementAndGet();
            }, executor).toCompletableFuture();
            return result;
        }

        TaskReport receipt() {
            return TaskReport.newBuilder().setAttempt(request.taskRequest().getAttempt())
                    .setState(TaskState.TASK_STATE_FINISHED).setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                    .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
        }

        void deliver() {
            var receipt = receipt();
            try (var publication = tracker.enterReportPublication(request, projection(request, receipt), false)) {
                tracker.recordExecutionDrain(request, receipt);
                publication.accepted();
            }
        }
    }

    private static void enter(CoordinatorTaskTracker tracker, SubmitTaskRequest request, String task) {
        tracker.registerTaskRequest(task, request);
        tracker.bindDispatchTarget(request, TestWorkerInfoBuilder.active(WORKER, "worker-host", 8001, 8002));
        tracker.enterTaskDispatch(request);
    }

    private static TaskStatusReport projection(SubmitTaskRequest request, TaskReport receipt) {
        return new TaskStatusReport(TASK, PARENT, 0, 0, "WRITE", WORKER, "FINISHED",
                null, null, null, 1L, 1000L, null, null,
                TaskAttemptDescriptor.from(request.taskRequest().getAttempt()), receipt.toByteArray());
    }
}
