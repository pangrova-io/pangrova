package org.pangrova.coordinator.query.execution.dispatch.dag.runtime;

import org.junit.jupiter.api.Test;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.execution.task.StageDispatchRecord;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.DispatchCanceller;
import org.pangrova.coordinator.query.execution.dispatch.shuffle.UnavailableExternalShuffleLifecycle;
import org.pangrova.coordinator.query.stage.StageDAG;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.testinfra.SourceFreeQueryFixture;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.testing.testkit.constants.TestObservability;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises real lifecycle state without dispatching or manufacturing task success. */
class DAGLifecycleCancellationTest {
    @Test
    void successfulTerminalEventReachesEarlyAndLateObservers() {
        try (var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
            var lifecycle = lifecycle(remote);
            var state = state();
            lifecycle.registerQuery(state.queryId(), state.dag(), null);
            var outcomes = new CopyOnWriteArrayList<Boolean>();
            lifecycle.onQueryTerminal(state.queryId(), outcomes::add);

            lifecycle.completeDurable(state.queryId(), state.dag(), new CompletableFuture<>());
            lifecycle.onQueryTerminal(state.queryId(), outcomes::add);

            assertThat(outcomes).containsExactly(true, true);
            lifecycle.clearQuery(state.queryId());
        }
    }

    @Test
    void retiringComputeKeepsTheOriginalQueryTerminalObserversForTheResult() {
        try (var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
            var lifecycle = lifecycle(remote);
            var compute = state();
            lifecycle.registerQuery(compute.queryId(), compute.dag(), null);
            lifecycle.registerLiveExecution(compute);
            var outcomes = new CopyOnWriteArrayList<Boolean>();
            lifecycle.onQueryTerminal(compute.queryId(), outcomes::add);

            assertThat(lifecycle.retireRecoveredCompute(compute)).isTrue();
            compute.completion().complete(null);
            assertThat(lifecycle.liveExecution(compute.queryId())).isNull();
            assertThat(outcomes).isEmpty();

            var result = compute.dag().withStages(compute.queryId());
            lifecycle.registerQuery(compute.queryId(), result, null);
            assertThat(lifecycle.retireRecoveredCompute(compute)).isFalse();
            lifecycle.completeDurable(compute.queryId(), result, new CompletableFuture<>());
            assertThat(outcomes).containsExactly(true);
            lifecycle.clearQuery(compute.queryId());
        }
    }

    @Test
    void failureAndCancellationReleasePendingTerminalObservers() {
        try (var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
            var lifecycle = lifecycle(remote);
            var state = state();
            lifecycle.registerQuery(state.queryId(), state.dag(), null);
            var outcomes = new CopyOnWriteArrayList<Boolean>();
            lifecycle.onQueryTerminal(state.queryId(), outcomes::add);

            lifecycle.failQuery(state.queryId(), state.dag());
            lifecycle.clearQuery(state.queryId());

            assertThat(outcomes).containsExactly(false);

            String cancelledQuery = "cancelled-terminal-observer";
            lifecycle.registerQuery(cancelledQuery, state.dag(), null);
            var cancelledOutcomes = new CopyOnWriteArrayList<Boolean>();
            lifecycle.onQueryTerminal(cancelledQuery, cancelledOutcomes::add);
            lifecycle.clearQuery(cancelledQuery);
            assertThat(cancelledOutcomes).containsExactly(false);
        }
    }

    @Test
    void completionRacingObserverRegistrationNeverLosesTheTerminalSignal() throws Exception {
        var threads = Executors.newFixedThreadPool(2);
        try (var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
            var lifecycle = lifecycle(remote);
            var dag = state().dag();
            for (int i = 0; i < 40; i++) {
                String queryId = "terminal-race-" + i;
                lifecycle.registerQuery(queryId, dag, null);
                var start = new CountDownLatch(1);
                var outcomes = new CopyOnWriteArrayList<Boolean>();
                var observer = threads.submit(() -> {
                    start.await();
                    lifecycle.onQueryTerminal(queryId, outcomes::add);
                    return null;
                });
                var completion = threads.submit(() -> {
                    start.await();
                    lifecycle.completeDurable(queryId, dag, new CompletableFuture<>());
                    return null;
                });
                start.countDown();
                observer.get(5, TimeUnit.SECONDS);
                completion.get(5, TimeUnit.SECONDS);
                assertThat(outcomes).containsExactly(true);
                lifecycle.clearQuery(queryId);
            }
        } finally {
            threads.shutdownNow();
            assertThat(threads.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Property(tries = 30, seed = "20261002")
    void registrationRacingCleanupAlwaysSettlesTheWait(
            @ForAll @IntRange(min = 0, max = 8) int contextReads) throws Exception {
        var threads = Executors.newFixedThreadPool(2);
        try (var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
            var lifecycle = lifecycle(remote);
            var state = state();
            lifecycle.registerQuery(state.queryId(), state.dag(), null);
            var start = new CountDownLatch(1);
            var registration = threads.submit(() -> {
                start.await();
                for (int i = 0; i < contextReads; i++) {
                    lifecycle.queryContext(state.queryId());
                }
                lifecycle.registerLiveExecution(state);
                return null;
            });
            var cleanup = threads.submit(() -> {
                start.await();
                lifecycle.clearQuery(state.queryId());
                return null;
            });
            start.countDown();
            registration.get(5, TimeUnit.SECONDS);
            cleanup.get(5, TimeUnit.SECONDS);
            assertCancelled(state);
        } finally {
            threads.shutdownNow();
            assertThat(threads.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void logicalCancellationReleasesFinalizersBeforePhysicalCleanupAndRetainsFailureForLateReports() {
        try (var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
            var lifecycle = lifecycle(remote);
            var state = state();
            lifecycle.registerQuery(state.queryId(), state.dag(), null);
            lifecycle.registerLiveExecution(state);
            var outcomes = new CopyOnWriteArrayList<Boolean>();
            lifecycle.onQueryTerminal(state.queryId(), outcomes::add);
            lifecycle.cancelLiveDispatch(state.queryId());
            assertCancelled(state);
            lifecycle.onQueryTerminal(state.queryId(), outcomes::add);
            assertThat(lifecycle.ownsQueryCompletion(state.queryId())).isTrue();
            assertThat(outcomes).containsExactly(false, false);
            lifecycle.clearQuery(state.queryId());
            assertThat(lifecycle.ownsQueryCompletion(state.queryId())).isFalse();
        }
    }

    @Test
    void clearingActiveDispatchSettlesItExceptionallyAndIsIdempotent() {
        try (var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
            var lifecycle = lifecycle(remote);
            var state = state();
            lifecycle.registerQuery(state.queryId(), state.dag(), null);
            lifecycle.registerLiveExecution(state);
            assertThat(state.completion().isDone()).isFalse();
            lifecycle.clearQuery(state.queryId());
            lifecycle.clearQuery(state.queryId());
            assertCancelled(state);
        }
    }

    @Test
    void cleanupBeforeRegistrationCannotLeaveAnUnownedDispatchWait() {
        try (var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
            var lifecycle = lifecycle(remote);
            var state = state();
            lifecycle.registerQuery(state.queryId(), state.dag(), null);
            lifecycle.clearQuery(state.queryId());
            lifecycle.registerLiveExecution(state);
            assertCancelled(state);
        }
    }

    @Test
    void duplicateRegistrationCannotReplaceTheOriginalCompletionOwner() {
        try (var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
            var lifecycle = lifecycle(remote);
            var state = state();
            lifecycle.registerQuery(state.queryId(), state.dag(), null);
            lifecycle.registerLiveExecution(state);
            assertThatThrownBy(() -> lifecycle.registerLiveExecution(state()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("already active");
            assertThat(state.completion().isDone()).isFalse();
            lifecycle.clearQuery(state.queryId());
            assertCancelled(state);
        }
    }

    @Test
    void clearingAlreadyFailedDispatchPreservesItsActualFailure() {
        try (var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
            var lifecycle = lifecycle(remote);
            var state = state();
            lifecycle.registerQuery(state.queryId(), state.dag(), null);
            lifecycle.registerLiveExecution(state);
            var failure = new IllegalStateException("actual failure");
            state.completion().completeExceptionally(failure);
            lifecycle.clearQuery(state.queryId());
            assertThatThrownBy(state.completion()::join).hasCause(failure);
        }
    }

    @Test
    void failedWorkerCancellationCannotKeepTheOriginalDagInstalled() {
        try (var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
            var cleanup = new IllegalStateException("First Worker cancel could not start");
            var laterFailure = new IllegalStateException("Later Worker cancel could not start");
            var attempted = new CopyOnWriteArrayList<String>();
            var canceller = new DispatchCanceller(new CoordinatorTaskTracker(), (query, task, host, port) -> {
                attempted.add(task);
                if (task.equals("original-task")) throw cleanup;
                if (task.equals("third-task")) throw laterFailure;
            });
            var lifecycle = new DAGLifecycleController(remote, canceller,
                    UnavailableExternalShuffleLifecycle.INSTANCE, null, List.of());
            var state = state();
            lifecycle.registerQuery(state.queryId(), state.dag(), null);
            var outcome = new CompletableFuture<Boolean>();
            lifecycle.onQueryTerminal(state.queryId(), outcome::complete);
            var retained = new StageDispatchRecord(0, new DispatchResult("localhost", "original-task", null),
                    10000, 10001);
            var surviving = new StageDispatchRecord(0, new DispatchResult("localhost", "second-task", null),
                    10002, 10003);
            var later = new StageDispatchRecord(0, new DispatchResult("localhost", "third-task", null),
                    10004, 10005);
            var original = new IllegalArgumentException("Could not restore original stage");
            DurableDAGControl.completeFailure(state.completion(), original, () -> lifecycle.failDispatch(
                    state.queryId(), state.dag(), state.cancelled(), List.of(retained, surviving, later)));
            assertThatThrownBy(state.completion()::join).hasCause(original);
            assertThat(original.getSuppressed()).containsExactly(cleanup);
            assertThat(cleanup.getSuppressed()).containsExactly(laterFailure);
            assertThat(attempted).containsExactly("original-task", "second-task", "third-task");
            assertThat(outcome).isDone();
            assertThat(outcome.join()).isFalse();
            assertThat(lifecycle.owns(state.queryId(), state.dag())).isFalse();
            var replacement = state();
            lifecycle.registerQuery(state.queryId(), replacement.dag(), null);
            assertThat(lifecycle.owns(state.queryId(), replacement.dag())).isTrue();
        }
    }

    private static DAGExecutionState state() {
        var compiler = new SqlCompiler();
        var query = compiler.compileToPlannedQuery("SELECT 1");
        var dag = StageDAG.fromFragmentedPlan(query.fragment()).withStages("lifecycle-q");
        return DAGExecutionState.create(new StageExecutionContext.Live(
                SourceFreeQueryFixture.session("lifecycle-q")), dag, compiler, null, null, ignored -> { });
    }

    private static DAGLifecycleController lifecycle(RemoteTaskDispatcher dispatcher) {
        return new DAGLifecycleController(dispatcher,
                new DispatchCanceller(dispatcher, new CoordinatorTaskTracker()),
                UnavailableExternalShuffleLifecycle.INSTANCE, null, List.of());
    }

    private static void assertCancelled(DAGExecutionState state) {
        assertThat(state.cancelled().get()).isTrue();
        assertThat(state.completion().isCompletedExceptionally()).isTrue();
        assertThatThrownBy(state.completion()::join).isInstanceOf(CancellationException.class);
    }
}
