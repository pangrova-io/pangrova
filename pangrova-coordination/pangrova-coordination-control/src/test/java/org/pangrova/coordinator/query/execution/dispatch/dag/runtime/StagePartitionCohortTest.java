package org.pangrova.coordinator.query.execution.dispatch.dag.runtime;

import org.junit.jupiter.api.Test;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.CanonicalTaskRequestTestFixture;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.DispatchCanceller;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.StagePartitionDispatcher.Candidate;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.testing.testkit.TestExchangeTransport;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.task.TaskManager;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Dispatch failures are injected at the transport boundary. Only the Worker can close an admission. */
class StagePartitionCohortTest {
    private static final String QUERY = "cohort-query";
    private static final String FIRST = "cohort-first";
    private static final String SECOND = "cohort-second";

    private final CoordinatorTaskTracker tracker = new CoordinatorTaskTracker();
    private final WorkerInfo worker = TestWorkerInfoBuilder.active("worker", "localhost", 8080, 8081);
    private final List<SubmitTaskRequest> sends = new ArrayList<>();
    private final List<List<TaskStateEvent>> commits = new ArrayList<>();
    private final CompletableFuture<DispatchResult> pending = new CompletableFuture<>();

    @Test
    void cohortCannotSpanQueriesOrOwnersEvenWithAnAcceptingJournalPort() {
        var dispatcher = dispatcher(commits::add, () -> pending);
        var second = candidate(SECOND, 1, worker);
        var request = second.request().taskRequest();
        var attempt = request.getAttempt();
        var owner = attempt.getExecutionOwner();
        int generation = 0;
        for (var other : List.of(attempt.toBuilder().setQueryOrJobId("other"),
                attempt.toBuilder().setExecutionOwner(owner.toBuilder().setOwnerId("other")),
                attempt.toBuilder().setExecutionOwner(owner.toBuilder().setOwnerIncarnation("other")),
                attempt.toBuilder().setExecutionOwner(owner.toBuilder().setFencingToken(2)))) {
            String taskId = SECOND + ++generation;
            var changed = SubmitTaskRequest.from(request.toBuilder().setAttempt(other.setTaskId(taskId)).build());
            assertThatThrownBy(() -> dispatcher.dispatchCohort(List.of(candidate(FIRST, 0, worker),
                    new Candidate(changed, worker)))).isInstanceOf(IllegalArgumentException.class);
            assertThat(commits).isEmpty();
            assertThat(sends).isEmpty();
            assertThat(tracker.getTaskRequest(FIRST)).isNull();
            assertThat(tracker.getTaskRequest(taskId)).isNull();
        }
    }

    @Test
    void rejectedCohortRetainsOriginalEventTimeAndRefusesWorkerSubstitution() {
        var candidates = pair(worker);
        var journalFailure = new IllegalStateException("task journal rejected cohort");
        var rejected = dispatcher(events -> {
            commits.add(events);
            throw journalFailure;
        }, () -> pending);
        assertThatThrownBy(() -> rejected.dispatchCohort(candidates)).isSameAs(journalFailure);
        assertThat(tracker.getTaskIds(QUERY)).isEmpty();
        assertThat(sends).isEmpty();
        var first = commits.get(0);
        assertThat(first).extracting(event -> event.context().eventId()).doesNotHaveDuplicates();
        var changed = TestWorkerInfoBuilder.active("other", "localhost", 8080, 8081);
        var next = dispatcher(commits::add, () -> pending);
        assertThatThrownBy(() -> next.dispatchCohort(List.of(candidates.get(0),
                new Candidate(candidates.get(1).request(), changed)))).isInstanceOf(IllegalStateException.class);
        assertThat(tracker.getTaskIds(QUERY)).isEmpty();
        assertThat(commits).hasSize(1);
        assertThat(sends).isEmpty();

        await().atMost(2, TimeUnit.SECONDS).until(() -> System.currentTimeMillis() > first.get(1).context().timestampMs());
        var issued = next.dispatchCohort(candidates);
        assertThat(commits).containsExactly(first, first);
        assertThat(issued).hasSize(2);
        assertThat(sends).containsExactly(issued.get(0).request(), issued.get(1).request());
        pending.completeExceptionally(new IllegalStateException("no acknowledgement"));
    }

    @Test
    void laterDeadlineExpiredDuringJournalClosesWholeCohortBeforeFirstSend() {
        var second = candidate(SECOND, 1, worker);
        var first = candidate(FIRST, 0, worker);
        var entered = new ArrayList<SubmitTaskRequest>();
        long limit = System.currentTimeMillis() + 1_000L;
        var expiring = SubmitTaskRequest.from(second.request().taskRequest().toBuilder().setDeadlineEpochMs(limit).build());
        var dispatcher = dispatcher(events -> {
            commits.add(events);
            await().atMost(3, TimeUnit.SECONDS).until(() -> System.currentTimeMillis() >= limit);
        }, () -> pending);
        var result = dispatcher.dispatchCohort(List.of(first, new Candidate(expiring, worker)), entered::add);
        assertThat(commits).singleElement().satisfies(events -> assertThat(events).hasSize(2));
        assertThat(sends).isEmpty();
        assertThat(entered).isEmpty();
        assertHeld(result);
    }

    @Test
    void uncertainTaskLocalLeaseStopsLaterRegistrationAndTransport() {
        var entered = new ArrayList<SubmitTaskRequest>();
        var result = dispatcher(commits::add, () -> pending).dispatchCohort(pair(worker), bound -> {
            entered.add(bound);
            throw new IllegalStateException("uncertain lease");
        });
        assertThat(entered).containsExactly(result.get(0).request());
        assertThat(sends).isEmpty();
        assertHeld(result);
    }

    @Test
    void aFailedEarlyAcknowledgementDuringPeerAdmissionStopsTheNextSend() {
        var result = dispatcher(commits::add, () -> pending).dispatchCohort(pair(worker), bound -> {
            if (bound.taskRequest().getAttempt().getTaskId().equals(SECOND)) {
                pending.completeExceptionally(new IllegalStateException("prior Worker lost"));
            }
        });
        assertThat(sends).containsExactly(result.get(0).request());
        assertHeld(result);
    }

    @Test
    void synchronousTransportFailureStopsTheRemainingCohortWithoutDiscardingEitherAttempt() {
        var failure = new IllegalStateException("transport outcome unknown");
        var result = dispatcher(commits::add, () -> {
            throw failure;
        }).dispatchCohort(pair(worker));
        assertThat(sends).containsExactly(result.get(0).request());
        assertThatThrownBy(result.get(0).acknowledgement()::join).hasCause(failure);
        assertHeld(result);
        assertThatThrownBy(() -> tracker.unregisterUndispatchedTask(QUERY, FIRST))
                .hasMessageContaining("actual drain evidence");
    }

    @Test
    void knownFailedFutureRetainsBothJournaledAdmissionsUntilExactWorkerSealsArrive() throws Exception {
        try (var manager = TaskManager.forHttpWiringOnly();
                var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider());
                var journal = new InMemoryQueryStateJournal()) {
            manager.requireControlEpochHandshake();
            manager.observeControlEpoch(1);
            var server = new WorkerHttpServer(new WorkerHttpServer.WorkerHttpConfig(0, "localhost", 0),
                    manager, TestExchangeTransport.INSTANCE);
            server.start();
            try {
                var actual = TestWorkerInfoBuilder.active("worker", "localhost", server.getPort(), 8081,
                        manager.workerExecutionIdentity());
                journal.appendQueryEventSync(new QueryStateEvent(JournalEventContext.create(100, "coordinator"),
                        QUERY, "SELECT 1", "{}", "RUNNING"));
                var dispatcher = dispatcher(events -> {
                    journal.appendTaskIssuancesSync(events);
                    commits.add(events);
                }, () -> CompletableFuture.failedFuture(new IllegalStateException("HTTP admission unknown")));
                var result = dispatcher.dispatchCohort(pair(actual));
                assertThat(sends).containsExactly(result.get(0).request());
                assertHeld(result);
                assertThat(commits).hasSize(1);
                var events = commits.get(0);
                assertThat(events).extracting(TaskStateEvent::taskId).containsExactly(FIRST, SECOND);
                for (int index = 0; index < events.size(); index++) {
                    assertThat(tracker.tryClaimQueryCleanup(QUERY)).isFalse();
                    var recovered = remote.recoverTaskDrain(events.get(index)).get(5, TimeUnit.SECONDS);
                    assertThat(recovered.isSuccess()).isTrue();
                    var receipt = recovered.executionDrainReceipt();
                    assertThat(receipt.getExecutionDrainState())
                            .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER);
                    assertThat(receipt.getAttempt()).isEqualTo(result.get(index).request().taskRequest().getAttempt());
                    tracker.recordExecutionDrain(result.get(index).request(), receipt);
                }
                assertThat(tracker.tryClaimQueryCleanup(QUERY)).isTrue();
                tracker.requireQueryExecutionDrained(QUERY);
                tracker.retireQueryIssuance(QUERY);
                assertThat(tracker.getTaskIds(QUERY)).isEmpty();
                assertThat(sends).hasSize(1);
            } finally {
                server.stop();
            }
        }
    }

    private void assertHeld(List<StagePartitionDispatcher.Issued> result) {
        assertThat(result).hasSize(2);
        assertThat(result).allSatisfy(issued -> {
            assertThat(issued.acknowledgement()).isCompletedExceptionally();
            String taskId = issued.request().taskRequest().getAttempt().getTaskId();
            assertThat(tracker.getTaskRequest(taskId)).isEqualTo(issued.request());
            assertThat(tracker.executionDrainReceipt(taskId)).isEmpty();
        });
        assertThat(tracker.tryClaimQueryCleanup(QUERY)).isFalse();
        assertThatThrownBy(() -> tracker.requireQueryExecutionDrained(QUERY)).hasMessageContaining("drain receipt");
    }

    private StagePartitionDispatcher dispatcher(Consumer<List<TaskStateEvent>> journal,
            java.util.function.Supplier<CompletableFuture<DispatchResult>> response) {
        TaskDispatcher transport = new TaskDispatcher() {
            @Override public DispatchResult dispatch(SubmitTaskRequest request, WorkerInfo target) {
                throw new AssertionError("Expected bound asynchronous transport");
            }

            @Override public CompletableFuture<DispatchResult> dispatchBoundAsync(
                    SubmitTaskRequest request, WorkerInfo target) {
                sends.add(request);
                return response.get();
            }
        };
        return new StagePartitionDispatcher(transport, new DispatchCanceller(transport, tracker),
                UnaryOperator.identity(), journal);
    }

    private static List<Candidate> pair(WorkerInfo worker) {
        return List.of(candidate(FIRST, 0, worker), candidate(SECOND, 1, worker));
    }

    private static Candidate candidate(String taskId, int partition, WorkerInfo worker) {
        var task = CanonicalTaskRequestTestFixture.builder(taskId, QUERY, 0, partition,
                TaskKind.TASK_KIND_READ, new byte[]{1})
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                        .setNativeMemoryBytes(1024))
                .setDeadlineEpochMs(System.currentTimeMillis() + 30_000).build();
        return new Candidate(SubmitTaskRequest.from(task), worker);
    }
}
