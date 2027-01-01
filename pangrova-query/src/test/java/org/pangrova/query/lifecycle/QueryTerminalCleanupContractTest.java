package org.pangrova.query.lifecycle;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.lifecycle.QueryExecutionCleanup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the actual lifecycle owner through its execution cleanup port. */
class QueryTerminalCleanupContractTest {
    @Test
    void successorWaitsForLocalExitBeforeSealAndRetainsTheSameTerminalAcrossReceiptLoss() {
        var fixture = new Fixture();
        var state = new QueryStateMachine();
        state.bindJournalGrant(new ExecutionAnchor("joined", "next", "inc", 2,
                Instant.now(), Instant.now().plusSeconds(60)));
        state.bindJoinedResultCleanup(() -> fixture.events.add("remote"));
        var published = new ArrayList<QueryStateEvent>();
        state.bindJoinedTerminal("a".repeat(64), event -> {
            published.add(event);
            if (published.size() == 1) throw new IllegalStateException("Unknown successor terminal");
        });
        state.retainJournalOwnership();
        assertThat(state.tryTransition(QueryState.FAILED)).isTrue();
        fixture.execution.awaitingExit = true;
        fixture.cleanup.complete("joined", state, "test");
        assertThat(fixture.events).containsExactly("cancel", "local");
        assertThat(published).isEmpty();

        fixture.execution.awaitingExit = false;
        fixture.cleanup.onDrainProgress("joined");
        fixture.cleanup.retryPending();
        assertThat(fixture.events).containsExactly("cancel", "local", "cancel", "local", "journal");
        fixture.clock.set(TimeUnit.SECONDS.toNanos(2));
        fixture.cleanup.retryPending();
        assertThat(published).hasSize(2);
        assertThat(published.get(1)).isSameAs(published.get(0));
        assertThat(fixture.events).endsWith("journal", "journal", "observability", "remote", "release");
        assertThat(state.physicalCleanupApplied()).isTrue();
    }

    @Test
    void failedQueryPublishesBeforeCancellationAndReleasesOnlyAfterCleanup() {
        var fixture = new Fixture();
        var state = terminal(QueryState.FAILED);
        fixture.cleanup.complete("failed", state, "test");
        fixture.cleanup.complete("failed", state, "test");
        assertThat(fixture.events).containsExactly("journal", "observability", "cancel", "cleanup", "release");
        assertThat(state.physicalCleanupApplied()).isTrue();
        assertThat(fixture.cleanup.isPending("failed")).isFalse();
    }

    @Test
    void finishedQueryDoesNotCancelCompletedExecution() {
        var fixture = new Fixture();
        fixture.cleanup.complete("finished", terminal(QueryState.FINISHED), "test");
        assertThat(fixture.events).containsExactly("journal", "observability", "cleanup", "release");
    }

    @Test
    void retirementFailureKeepsTheCompletedDrainAndDoesNotRepeatCancellation() {
        var fixture = new Fixture();
        fixture.rejectRelease = true;
        var state = terminal(QueryState.FAILED);
        fixture.cleanup.complete("conflict", state, "test");
        assertThat(fixture.cleanup.isPending("conflict")).isTrue();
        assertThat(state.physicalCleanupApplied()).isFalse();
        assertThat(state.status().drained()).isFalse();
        assertThat(fixture.events).containsExactly("journal", "observability", "cancel", "cleanup", "rejected");

        fixture.rejectRelease = false;
        fixture.clock.set(TimeUnit.MILLISECONDS.toNanos(101));
        fixture.cleanup.retryPending();
        fixture.cleanup.retryPending();
        assertThat(fixture.events).containsExactly(
                "journal", "observability", "cancel", "cleanup", "rejected", "release");
        assertThat(fixture.cleanup.isPending("conflict")).isFalse();
        assertThat(state.status().drained()).isTrue();
        assertThat(fixture.localReleaseNanos).containsExactly(fixture.clock.get());
    }

    @Test
    void rejectedOwnershipUsesOnlyLocalCreationCleanup() {
        var fixture = new Fixture();
        var state = new QueryStateMachine(true);
        state.resolveOwnership(false);
        assertThat(state.tryTransition(QueryState.FAILED)).isTrue();
        fixture.cleanup.complete("unadmitted", state, "test");
        assertThat(fixture.events).containsExactly("journal", "observability", "local", "release");
    }

    @Test
    void cleanupFailureKeepsItsBackoffWhenAnOperationExits() {
        var fixture = new Fixture();
        fixture.execution.incomplete = true;
        var state = terminal(QueryState.FAILED);
        fixture.cleanup.complete("pending", state, "test");
        assertThat(fixture.cleanup.isPending("pending")).isTrue();
        assertThat(state.physicalCleanupApplied()).isFalse();
        assertThat(fixture.events).containsExactly("journal", "observability", "cancel", "cleanup");

        fixture.execution.incomplete = false;
        fixture.cleanup.onDrainProgress("pending");
        fixture.cleanup.retryPending();
        assertThat(fixture.events).hasSize(4);
        fixture.clock.set(TimeUnit.MILLISECONDS.toNanos(101));
        fixture.cleanup.retryPending();
        fixture.cleanup.retryPending();
        assertThat(fixture.events).containsExactly(
                "journal", "observability", "cancel", "cleanup", "cancel", "cleanup", "release");
        assertThat(state.physicalCleanupApplied()).isTrue();
        assertThat(fixture.cleanup.isPending("pending")).isFalse();
    }

    @Test
    void localDrainWaitDoesNoWorkUntilTheLastOperationExits() {
        var fixture = new Fixture();
        fixture.execution.awaitingExit = true;
        var state = terminal(QueryState.FINISHED);
        fixture.cleanup.complete("live", state, "test");
        fixture.clock.set(TimeUnit.SECONDS.toNanos(31));
        fixture.cleanup.retryPending();
        assertThat(fixture.events).containsExactly("journal", "observability", "cleanup");
        assertThat(state.physicalCleanupApplied()).isFalse();

        fixture.execution.awaitingExit = false;
        fixture.cleanup.onDrainProgress("live");
        fixture.cleanup.onDrainProgress("live");
        assertThat(fixture.events).hasSize(3);
        fixture.cleanup.retryPending();
        fixture.cleanup.retryPending();
        assertThat(fixture.events).containsExactly("journal", "observability", "cleanup", "cleanup", "release");
        assertThat(state.physicalCleanupApplied()).isTrue();
    }

    @Test
    void observesAnExitBetweenTheDrainCheckAndEnteringTheWait() {
        var fixture = new Fixture();
        fixture.execution.awaitingExit = true;
        fixture.execution.afterCheck = () -> {
            fixture.execution.awaitingExit = false;
            fixture.cleanup.onDrainProgress("racing");
        };
        var state = terminal(QueryState.FINISHED);
        fixture.cleanup.complete("racing", state, "test");
        assertThat(state.physicalCleanupApplied()).isFalse();
        fixture.cleanup.retryPending();
        assertThat(state.physicalCleanupApplied()).isTrue();
        assertThat(fixture.events).containsExactly("journal", "observability", "cleanup", "cleanup", "release");
    }

    @Test
    void rejectedImmediateDispatchRemainsDueForCleanupSweep() throws Exception {
        var fixture = new Fixture();
        fixture.execution.awaitingExit = true;
        var state = terminal(QueryState.FINISHED);
        fixture.cleanup.complete("rejected", state, "test");
        var rejected = new CountDownLatch(1);
        var timer = new ScheduledThreadPoolExecutor(1);
        timer.setRemoveOnCancelPolicy(true);
        fixture.cleanup.startRetryDispatch(timer, task -> {
            rejected.countDown();
            throw new RejectedExecutionException("Cleanup worker has reached its capacity");
        });
        try {
            fixture.execution.awaitingExit = false;
            fixture.cleanup.onDrainProgress("rejected");
            assertThat(rejected.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(state.physicalCleanupApplied()).isFalse();
            fixture.cleanup.retryPending();
            assertThat(state.physicalCleanupApplied()).isTrue();
        } finally {
            fixture.cleanup.stopRetryDispatch();
            timer.shutdownNow();
            assertThat(timer.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void localReleaseObservationIncludesRetryAndDoesNotInventGlobalRetirement() {
        var fixture = new Fixture();
        fixture.retired = false;
        fixture.execution.awaitingExit = true;
        var state = terminal(QueryState.FINISHED);
        fixture.clock.set(TimeUnit.MILLISECONDS.toNanos(10));
        fixture.cleanup.complete("retiring", state, "test");
        assertThat(fixture.localReleaseNanos).isEmpty();
        fixture.clock.set(TimeUnit.MILLISECONDS.toNanos(50));
        fixture.execution.awaitingExit = false;
        fixture.cleanup.onDrainProgress("retiring");
        fixture.cleanup.retryPending();
        fixture.cleanup.retryPending();
        fixture.cleanup.complete("retiring", state, "test");
        assertThat(fixture.localReleaseNanos).containsExactly(TimeUnit.MILLISECONDS.toNanos(40));
        assertThat(state.physicalCleanupApplied()).isTrue();
        assertThat(state.status().drained()).isFalse();
        state.confirmPhysicalRetirement();
        assertThat(state.status().drained()).isTrue();
        assertThat(fixture.localReleaseNanos).hasSize(1);
    }

    @Test
    void localReleaseObserverFailureDoesNotKeepCompletionPending() {
        var fixture = new Fixture();
        fixture.failObservation = true;
        var state = terminal(QueryState.FINISHED);
        fixture.cleanup.complete("observer-error", state, "test");
        fixture.cleanup.complete("observer-error", state, "test");
        assertThat(state.physicalCleanupApplied()).isTrue();
        assertThat(fixture.cleanup.isPending("observer-error")).isFalse();
        assertThat(fixture.localReleaseNanos).hasSize(1);
    }

    @Test
    void rejectedOutputWaitsForTheOriginalTerminalAndEveryWriterToExit() {
        var fixture = new Fixture();
        var state = rejected(fixture, QueryState.FAILED);
        fixture.execution.awaitingExit = true;
        fixture.failTerminal = true;
        assertThatThrownBy(() -> fixture.cleanup.complete("insert", state, "rejected"))
                .isInstanceOf(IllegalStateException.class).hasMessage("Unknown terminal");
        assertThat(fixture.events).doesNotContain("reclaim", "release");
        fixture.failTerminal = false;
        fixture.clock.set(TimeUnit.MILLISECONDS.toNanos(101));
        fixture.cleanup.retryPending();
        assertThat(state.terminalEffectsApplied()).isTrue();
        assertThat(fixture.events).doesNotContain("reclaim", "release");
        fixture.execution.awaitingExit = false;
        fixture.rejectRelease = true;
        fixture.cleanup.onDrainProgress("insert");
        fixture.cleanup.retryPending();
        assertThat(fixture.events).endsWith("reclaim", "rejected");
        fixture.rejectRelease = false;
        fixture.clock.set(TimeUnit.MILLISECONDS.toNanos(302));
        fixture.cleanup.retryPending();
        assertThat(fixture.events).endsWith("reclaim", "rejected", "release").containsOnlyOnce("reclaim");
    }

    @Test
    void cancellationNeverGrantsPermissionToRemoveRejectedOutput() {
        var fixture = new Fixture();
        var state = rejected(fixture, QueryState.CANCELLED);
        fixture.cleanup.complete("insert", state, "cancelled");
        assertThat(fixture.events).doesNotContain("reclaim").endsWith("release");
    }

    private static QueryStateMachine rejected(Fixture fixture, QueryState target) {
        var state = new QueryStateMachine();
        var grant = new ExecutionAnchor("insert", "coord", "inc", 1, Instant.now(), Instant.now().plusSeconds(60));
        state.bindJournalGrant(grant);
        var receipt = QueryAcceptance.pending(new QueryAcceptanceRequest("writer",
                "a".repeat(64), "b".repeat(64)), grant.executionId(), 30000);
        var queued = new QueryStateEvent(JournalEventContext.create(System.currentTimeMillis(), grant.ownerId()),
                grant.executionId(), "INSERT INTO orders VALUES (3)", null, QueryState.QUEUED.name(), null, receipt);
        state.bindJournalPublisher(queued, ignored -> true, event -> {
            if (fixture.failTerminal) throw new IllegalStateException("Unknown terminal");
        }, ignored -> fixture.events.add("exit"));
        assertThatThrownBy(() -> state.bindRejectedWriteCleanup(null, () -> {}))
                .isInstanceOf(IllegalStateException.class);
        state.bindRejectedWriteCleanup(grant, () -> fixture.events.add("reclaim"));
        assertThatThrownBy(() -> state.bindRejectedWriteCleanup(grant, () -> {}))
                .isInstanceOf(IllegalStateException.class);
        assertThat(state.tryTransition(target)).isTrue();
        return state;
    }

    private static QueryStateMachine terminal(QueryState target) {
        var state = new QueryStateMachine();
        if (target == QueryState.FINISHED) state.toFinisher().run();
        else assertThat(state.tryTransition(target)).isTrue();
        return state;
    }

    private static final class Fixture {
        private final List<String> events = new ArrayList<>();
        private final AtomicLong clock = new AtomicLong();
        private final List<Long> localReleaseNanos = new ArrayList<>();
        private boolean retired = true;
        private boolean failObservation;
        private boolean failTerminal;

        private void journal(QueryTerminalCleanup.Context context) {
            events.add("journal");
            var state = context.state();
            if (state.hasJoinedTerminal()) {
                state.publishJoinedTerminal(state.journalEvent(state.getState(), () -> new QueryStateEvent(
                        JournalEventContext.create(System.currentTimeMillis(), state.journalGrant().ownerId()),
                        context.queryId(), null, null, state.getState().name())));
            } else if (state.hasJournalPublisher()) {
                state.publishJournalTerminal(state.journalEvent(state.getState(), () -> new QueryStateEvent(
                        JournalEventContext.create(System.currentTimeMillis(), state.journalGrant().ownerId()),
                        context.queryId(), "INSERT INTO orders VALUES (3)", null, state.getState().name())));
            }
        }
        private boolean rejectRelease;
        private final Execution execution = new Execution(events);
        private final QueryTerminalCleanup cleanup = new QueryTerminalCleanup(
                execution, this::journal, ignored -> events.add("observability"),
                context -> {
                    if (rejectRelease) {
                        events.add("rejected");
                        throw new IllegalStateException("Retirement conflict");
                    }
                    assertThat(context.state().claimPhysicalCleanup(retired)).isTrue();
                    events.add("release");
                }, clock::get, nanos -> {
                    localReleaseNanos.add(nanos);
                    if (failObservation) throw new IllegalStateException("Observer failure");
                });
    }

    /** Test-only execution peer; actual tracker/Native ownership is tested separately. */
    private static final class Execution implements QueryExecutionCleanup {
        private final List<String> events;
        private boolean incomplete;
        private boolean awaitingExit;
        private Runnable afterCheck = () -> { };
        private Execution(List<String> events) { this.events = events; }
        @Override public void cancelDispatchedTasks(String queryId) { events.add("cancel"); }
        @Override public boolean tryCleanupQuery(String queryId,
                org.pangrova.execution.api.ownership.ExecutionAnchor originalGrant) {
            events.add("cleanup");
            if (incomplete) throw new IllegalStateException("Required cleanup failed");
            boolean ready = !awaitingExit;
            afterCheck.run();
            return ready;
        }
        @Override public boolean tryCleanupUnadmittedQuery(String queryId) {
            events.add("local");
            return !awaitingExit;
        }
    }
}
