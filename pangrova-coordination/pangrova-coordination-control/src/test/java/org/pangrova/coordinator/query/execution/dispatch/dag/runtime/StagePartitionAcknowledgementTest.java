package org.pangrova.coordinator.query.execution.dispatch.dag.runtime;

import org.pangrova.coordinator.enums.ScheduledTaskState;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.CanonicalTaskRequestTestFixture;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.DispatchCanceller;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskKind;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit boundaries for delayed HTTP acknowledgement; these transport values are not Native result evidence. */
class StagePartitionAcknowledgementTest {
    private static final String QUERY = "early-http-query";
    private static final String TASK = "actual-issued-task";
    private final CoordinatorTaskTracker tracker = new CoordinatorTaskTracker();
    private final ControlledAcknowledgement transport = new ControlledAcknowledgement();
    private final WorkerInfo worker = TestWorkerInfoBuilder.active("worker", "localhost", 8080, 8081);
    private final StagePartitionDispatcher partitions = new StagePartitionDispatcher(
            transport, new DispatchCanceller(transport, tracker), java.util.function.UnaryOperator.identity());

    @Test
    void workerDispatchObservesTheExactFrozenSealBeforeAcknowledgement() throws Exception {
        try (var journal = new org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal()) {
            var context = org.pangrova.query.api.journal.JournalEventContext.create(100, "owner");
            journal.appendQueryEventSync(new org.pangrova.query.api.journal.QueryStateEvent(
                    context, QUERY, "SELECT 1", "{}", "RUNNING"));
            var committed = new AtomicReference<List<TaskStateEvent>>();
            TaskDispatcher probeTransport = new TaskDispatcher() {
                @Override public DispatchResult dispatch(SubmitTaskRequest request, WorkerInfo target) {
                    throw new AssertionError("Expected asynchronous dispatch");
                }

                @Override public CompletableFuture<DispatchResult> dispatchAsync(
                        SubmitTaskRequest request, WorkerInfo target) {
                    var facts = committed.get();
                    assertThat(facts).hasSize(1);
                    var issuance = facts.get(0).issuance();
                    assertThat(issuance.workerHost()).isEqualTo(target.host());
                    assertThat(issuance.workerHttpPort()).isEqualTo(target.httpPort());
                    assertThat(org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(request.taskRequest())
                            .toByteArray()).containsExactly(issuance.admissionSeal());
                    return CompletableFuture.completedFuture(result(TASK));
                }
            };
            var dispatcher = new StagePartitionDispatcher(probeTransport, new DispatchCanceller(probeTransport, tracker),
                    java.util.function.UnaryOperator.identity(), facts -> {
                        journal.appendTaskIssuancesSync(facts);
                        committed.set(facts);
                    });
            assertThat(dispatcher.dispatch(request(5_000), worker).acknowledgement().join().taskId()).isEqualTo(TASK);
        }
    }

    @Test
    void cohortRegistersEachActualTaskBeforeImmediateTransportEntry() {
        var committed = new AtomicReference<List<TaskStateEvent>>();
        var entered = new java.util.ArrayList<SubmitTaskRequest>();
        var sent = new java.util.ArrayList<SubmitTaskRequest>();
        TaskDispatcher immediate = new TaskDispatcher() {
            @Override public DispatchResult dispatch(SubmitTaskRequest request, WorkerInfo target) {
                throw new AssertionError("Expected asynchronous dispatch");
            }

            @Override public CompletableFuture<DispatchResult> dispatchAsync(
                    SubmitTaskRequest request, WorkerInfo target) {
                assertThat(committed.get()).hasSize(2);
                assertThat(entered).contains(request);
                assertThat(tracker.getTaskRequest(request.taskRequest().getAttempt().getTaskId()))
                        .isEqualTo(request);
                sent.add(request);
                return CompletableFuture.completedFuture(result(request.taskRequest().getAttempt().getTaskId()));
            }
        };
        var dispatcher = new StagePartitionDispatcher(immediate, new DispatchCanceller(immediate, tracker),
                java.util.function.UnaryOperator.identity(), committed::set);
        var other = SubmitTaskRequest.from(CanonicalTaskRequestTestFixture.builder(
                "second-issued-task", QUERY, 0, 1, TaskKind.TASK_KIND_READ, new byte[] {1})
                .setResourceGrant(org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                        .setGrantId("grant").setCpuSlots(1).setNativeMemoryBytes(1024))
                .setDeadlineEpochMs(System.currentTimeMillis() + 5_000).build());
        var issued = dispatcher.dispatchCohort(List.of(
                new StagePartitionDispatcher.Candidate(request(5_000), worker),
                new StagePartitionDispatcher.Candidate(other, worker)), bound -> {
                    assertThat(committed.get()).hasSize(2);
                    assertThat(sent).hasSize(entered.size());
                    entered.add(bound);
                });

        assertThat(entered).containsExactlyElementsOf(sent);
        assertThat(issued.stream().map(entry -> entry.acknowledgement().join().taskId()))
                .containsExactly(TASK, "second-issued-task");
    }

    @Test
    void sdkIssuanceWithoutDurableJournalCannotAllocateOrDispatch() {
        assertThatThrownBy(() -> partitions.dispatchSdkWrite(request(5_000), worker, ignored -> {
            throw new AssertionError("An unjournalled SDK writer cannot allocate");
        })).hasMessageContaining("durable task journal");
        assertThat(tracker.getTaskRequest(TASK)).isNull();
        assertThat(transport.dispatched).isFalse();
    }

    @Test
    void sdkAllocationFailureDiscardsPreparedTaskBeforeJournalAndTransport() {
        var dispatcher = new StagePartitionDispatcher(transport, new DispatchCanceller(transport, tracker),
                java.util.function.UnaryOperator.identity(), ignored -> {
                    throw new AssertionError("An unallocated SDK writer cannot be journaled");
                });
        assertThatThrownBy(() -> dispatcher.dispatchSdkWrite(request(5_000), worker, bound -> {
            assertThat(bound.taskRequest().getAttempt().getWorkerExecutionIdentity())
                    .isEqualTo(worker.workerExecutionIdentity().toProto());
            assertThat(tracker.getTaskRequest(TASK)).isEqualTo(bound);
            throw new IllegalStateException("Original planning authority no longer available");
        })).hasMessageContaining("Original planning authority");
        assertThat(tracker.getTaskRequest(TASK)).isNull();
        assertThat(transport.dispatched).isFalse();
    }

    @Test
    void journalRejectionDiscardsThePreparedAttemptWithoutSendingHttp() {
        var journal = new org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal();
        journal.close();
        var dispatcher = new StagePartitionDispatcher(transport, new DispatchCanceller(transport, tracker),
                java.util.function.UnaryOperator.identity(), journal::appendTaskIssuancesSync);

        assertThatThrownBy(() -> dispatcher.dispatch(request(5_000), worker))
                .isInstanceOf(org.pangrova.persistence.query.api.exception.JournalWriteException.class);
        assertThat(tracker.getTaskRequest(TASK)).isNull();
        assertThat(transport.dispatched).isFalse();
    }

    @Test
    void failedDurableReadLeaseAfterEnteringIssuanceRequiresActualDrainWithoutSendingHttp() {
        var committed = new AtomicReference<List<TaskStateEvent>>();
        var dispatcher = new StagePartitionDispatcher(transport, new DispatchCanceller(transport, tracker),
                java.util.function.UnaryOperator.identity(), committed::set);
        var issued = dispatcher.dispatch(request(5_000), worker, bound -> {
            assertThat(committed.get()).hasSize(1);
            assertThat(tracker.getTaskRequest(TASK)).isEqualTo(bound);
            throw new IllegalStateException("lease transaction uncertain");
        });
        assertThatThrownBy(() -> issued.acknowledgement().join())
                .hasRootCauseMessage("lease transaction uncertain");
        assertThat(transport.dispatched).isFalse();
        assertThat(tracker.getTaskRequest(TASK)).isNotNull();
        assertThatThrownBy(() -> tracker.requireQueryExecutionDrained(QUERY)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void lateAcknowledgementPreservesTheAcceptedTerminalAttemptBeforePublishingItsFuture() {
        var issued = partitions.dispatch(request(5_000), worker);
        assertThat(tracker.updateTaskState(QUERY, TASK, "FINISHED")).isTrue();
        var observed = issued.acknowledgement().thenApply(result -> tracker.getTaskState(QUERY, result.taskId()));
        transport.response.complete(result(TASK));
        assertThat(observed.join()).isEqualTo(ScheduledTaskState.FINISHED);
        assertThat(tracker.getWorkerForTask(TASK)).isEqualTo(worker.workerId());
        assertThatThrownBy(() -> tracker.unregisterSettledTask(QUERY, TASK))
                .hasMessageContaining("actual drain evidence");
        assertThat(tracker.getTaskRequest(TASK)).isNotNull();
    }

    @Test
    void missingHttpAcknowledgementExpiresAtTheActualCanonicalTaskDeadline() {
        var issued = partitions.dispatch(request(300), worker);
        assertThat(tracker.updateTaskState(QUERY, TASK, "FINISHED")).isTrue();
        assertThatThrownBy(() -> issued.acknowledgement().get(2, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
        assertThat(transport.response).isCompletedExceptionally();
        assertThatThrownBy(() -> tracker.unregisterSettledTask(QUERY, TASK))
                .hasMessageContaining("actual drain evidence");
        assertThat(tracker.getTaskAttempt(TASK)).isNotNull();
        assertThat(tracker.getTaskRequest(TASK)).isNotNull();
    }

    @Test
    void changedAcknowledgementCannotReplaceTheIssuedTaskIdentity() {
        var issued = partitions.dispatch(request(5_000), worker);
        transport.response.complete(result("different-task"));
        assertThatThrownBy(() -> issued.acknowledgement().join())
                .hasCauseInstanceOf(IllegalStateException.class);
        assertThat(tracker.getTaskState(QUERY, TASK)).isEqualTo(ScheduledTaskState.SCHEDULED);
    }

    @Test
    void privateSourceBindingFollowsAccessBindingAndPrecedesTrackedAdmission() {
        var accessComplete = new java.util.concurrent.atomic.AtomicBoolean();
        var bound = new java.util.concurrent.atomic.AtomicReference<SubmitTaskRequest>();
        TaskDispatcher binding = new TaskDispatcher() {
            @Override public SubmitTaskRequest bindSourceInput(SubmitTaskRequest request) {
                assertThat(accessComplete).isTrue();
                assertThat(request.taskRequest().getAttempt().getWorkerExecutionIdentity())
                        .isEqualTo(worker.workerExecutionIdentity().toProto());
                var result = request.withBoundTask(request.taskRequest().toBuilder()
                        .setDeadlineEpochMs(request.taskRequest().getDeadlineEpochMs() - 1).build());
                bound.set(result);
                return result;
            }
            @Override public DispatchResult dispatch(SubmitTaskRequest request, WorkerInfo target) {
                throw new AssertionError("Expected asynchronous dispatch");
            }
            @Override public CompletableFuture<DispatchResult> dispatchAsync(
                    SubmitTaskRequest request, WorkerInfo target) {
                assertThat(request).isSameAs(bound.get());
                assertThat(tracker.getTaskRequest(TASK)).isEqualTo(request);
                return transport.response;
            }
        };
        var dispatcher = new StagePartitionDispatcher(binding, new DispatchCanceller(binding, tracker), request -> {
            assertThat(request.taskRequest().getAttempt().getWorkerExecutionIdentity())
                    .isEqualTo(worker.workerExecutionIdentity().toProto());
            accessComplete.set(true);
            return request;
        });
        assertThat(dispatcher.dispatch(request(5_000), worker).request()).isSameAs(bound.get());
    }

    @Test
    void aPreviouslyBoundPhysicalWorkerCannotBeReplacedBeforeDispatch() {
        var bound = transport.bindWorkerIdentity(request(5_000), worker);
        var replacement = TestWorkerInfoBuilder.active("replacement", "localhost", 8080, 8081);

        assertThatThrownBy(() -> partitions.dispatch(bound, replacement))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("registered Worker incarnation");
        assertThat(tracker.getTaskRequest(TASK)).isNull();
        assertThat(transport.response).isNotDone();
    }

    private static SubmitTaskRequest request(long durationMillis) {
        return SubmitTaskRequest.from(CanonicalTaskRequestTestFixture.builder(
                TASK, QUERY, 0, 0, TaskKind.TASK_KIND_READ, new byte[] {1})
                .setResourceGrant(org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                        .setGrantId("grant").setCpuSlots(1).setNativeMemoryBytes(1024))
                .setDeadlineEpochMs(System.currentTimeMillis() + durationMillis).build());
    }

    private static DispatchResult result(String task) {
        return new DispatchResult("localhost", task, new ResultEndpoint("localhost", 8081, "ticket", "grpc"));
    }

    private static final class ControlledAcknowledgement implements TaskDispatcher {
        private final CompletableFuture<DispatchResult> response = new CompletableFuture<>();
        private boolean dispatched;

        @Override public CompletableFuture<DispatchResult> dispatchAsync(SubmitTaskRequest request, WorkerInfo worker) {
            dispatched = true;
            return response;
        }

        @Override public DispatchResult dispatch(SubmitTaskRequest request, WorkerInfo worker) {
            throw new AssertionError("The shared boundary must use its asynchronous dispatch port");
        }
    }
}
