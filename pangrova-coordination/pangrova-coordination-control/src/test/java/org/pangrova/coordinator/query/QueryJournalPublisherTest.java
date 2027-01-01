package org.pangrova.coordinator.query;

import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.lifecycle.QueryExecutionCleanup;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.lifecycle.QueryTerminalCleanup;

import java.time.Instant;
import java.util.ArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryJournalPublisherTest {
    private static QueryStateEvent admitted(String id) {
        var request = new QueryAcceptanceRequest("alice", "a".repeat(64), "b".repeat(64));
        var accepted = QueryAcceptance.pending(request, id, QueryAcceptance.DEFAULT_RETENTION_MS);
        return new QueryStateEvent(JournalEventContext.create(1000, "c"), id,
                "SET [redacted]", null, QueryState.QUEUED.name(), null, accepted);
    }

    @Test
    void onlyTheBoundGrantCanReserveBeforeTerminalAndOutsideTheStateMonitor() {
        var state = new QueryStateMachine();
        var grant = new ExecutionAnchor("q", "c", "inc", 1, Instant.EPOCH, Instant.EPOCH.plusSeconds(30));
        var reservations = new ArrayList<ExecutionAnchor>();
        state.bindJournalGrant(grant);
        assertThat(state.reserveJournalStatement()).isFalse();
        state.bindJournalPublisher(admitted("q"), original -> {
            assertThat(Thread.holdsLock(state)).isFalse();
            return reservations.add(original);
        }, ignored -> { }, ignored -> { });
        state.bindJournalGrant(new ExecutionAnchor("q", "c", "inc", 2, Instant.EPOCH, Instant.EPOCH.plusSeconds(60)));
        assertThat(state.reserveJournalStatement()).isFalse();
        state.bindJournalGrant(grant);
        assertThat(state.reserveJournalStatement()).isTrue();
        assertThat(state.tryTransition(QueryState.CANCELLED)).isTrue();
        assertThat(state.reserveJournalStatement()).isFalse();
        assertThat(reservations).containsExactly(grant);
    }

    @Test
    void localOnlyCleanupCannotProvePhysicalExitOfAnAcceptedGrant() {
        var journal = new QueryJournalLifecycle(new InMemoryQueryStateJournal());
        var state = new QueryStateMachine(true);
        state.resolveOwnership(false);
        state.bindJournalGrant(new ExecutionAnchor("q", "c", "inc", 1, Instant.EPOCH, Instant.EPOCH.plusSeconds(30)));
        var exits = new ArrayList<ExecutionAnchor>();
        state.bindJournalPublisher(admitted("q"), ignored -> false, event -> {
            throw new IllegalStateException("Journal unavailable");
        }, exits::add);
        assertThat(state.tryTransition(QueryState.FAILED)).isTrue();
        var events = new ArrayList<String>();
        var execution = new QueryExecutionCleanup() {
            @Override public void cancelDispatchedTasks(String id) { events.add("cancel"); }
            @Override public boolean tryCleanupQuery(String id, ExecutionAnchor original) {
                events.add("drain");
                return true;
            }
            @Override public boolean tryCleanupUnadmittedQuery(String id) {
                events.add("local");
                return true;
            }
        };
        var cleanup = new QueryTerminalCleanup(execution, journal::terminal,
                ignored -> events.add("published"), ignored -> events.add("release"), System::nanoTime);
        assertThatThrownBy(() -> cleanup.complete("q", state, "lost")).hasMessage("Journal unavailable")
                .satisfies(error -> assertThat(error.getSuppressed()).singleElement()
                        .extracting(Throwable::getMessage)
                        .isEqualTo("Journal cleanup requires the original admitted query"));
        assertThat(events).isEmpty();
        assertThat(exits).isEmpty();
        assertThat(cleanup.isPending("q")).isTrue();
        journal.close();
    }

    @Test
    void failedExitKeepsTheOriginalPublicationPendingAndNeverRepeatsTheDrain() {
        var journal = new QueryJournalLifecycle(new InMemoryQueryStateJournal());
        var state = new QueryStateMachine();
        var grant = new ExecutionAnchor("q", "c", "inc", 1, Instant.EPOCH, Instant.EPOCH.plusSeconds(30));
        state.bindJournalGrant(grant);
        var events = new ArrayList<String>();
        var publications = new ArrayList<QueryStateEvent>();
        var exits = new ArrayList<ExecutionAnchor>();
        var failure = new IllegalStateException("Exit unavailable");
        state.bindJournalPublisher(admitted("q"), ignored -> false, event -> {
            publications.add(event);
            if (publications.size() < 3) throw new IllegalStateException("Journal unavailable");
        }, anchor -> {
            exits.add(anchor);
            if (exits.size() == 1) throw failure;
        });
        state.toFinisher().run();
        var execution = new QueryExecutionCleanup() {
            @Override public void cancelDispatchedTasks(String id) {
                throw new AssertionError("Finished query cannot be cancelled");
            }

            @Override public boolean tryCleanupQuery(String id, ExecutionAnchor original) {
                assertThat(original).isSameAs(grant);
                events.add("drain");
                return true;
            }

            @Override public boolean tryCleanupUnadmittedQuery(String id) {
                throw new AssertionError("Accepted query cannot take the unadmitted path");
            }
        };
        var cleanup = new QueryTerminalCleanup(execution, journal::terminal,
                ignored -> events.add("published"), context -> {
                    events.add("release");
                    context.state().claimPhysicalCleanup(true);
                }, System::nanoTime);
        assertThatThrownBy(() -> cleanup.complete("q", state, "first")).hasMessage("Journal unavailable")
                .satisfies(error -> assertThat(error.getSuppressed()).containsExactly(failure));
        assertThat(exits).containsExactly(grant);
        assertThatThrownBy(() -> cleanup.complete("q", state, "second")).hasMessage("Journal unavailable")
                .satisfies(error -> assertThat(error.getSuppressed()).isEmpty());
        assertThat(exits).containsExactly(grant, grant);
        assertThat(events).containsExactly("drain");
        assertThat(cleanup.isPending("q")).isTrue();
        assertThat(state.physicalCleanupApplied()).isFalse();

        cleanup.complete("q", state, "third");
        assertThat(cleanup.isPending("q")).isFalse();
        assertThat(publications).hasSize(3);
        assertThat(publications.get(1)).isSameAs(publications.get(0));
        assertThat(publications.get(2)).isSameAs(publications.get(0));
        assertThat(events).containsExactly("drain", "published", "release");
        assertThat(exits).containsExactly(grant, grant);
        journal.close();
    }

    @Test
    void onlyTheOriginalAuthorityReceivesTheSameTerminalEventAfterUncertainty() {
        var local = new InMemoryQueryStateJournal();
        var journal = new QueryJournalLifecycle(local);
        var state = new QueryStateMachine();
        var sent = new ArrayList<QueryStateEvent>();
        var exits = new ArrayList<ExecutionAnchor>();
        var initial = admitted("q");
        assertThatThrownBy(() -> state.bindJournalPublisher(initial, ignored -> false, sent::add, exits::add))
                .isInstanceOf(IllegalStateException.class);
        state.bindJournalGrant(new ExecutionAnchor("q", "c", "inc", 1, Instant.EPOCH, Instant.EPOCH.plusSeconds(30)));
        assertThatThrownBy(() -> state.bindJournalPublisher(admitted("other"), ignored -> false,
                sent::add, exits::add))
                .isInstanceOf(IllegalStateException.class);
        assertThat(state.hasJournalOwnership()).isFalse();
        state.bindJournalPublisher(initial, ignored -> false, event -> {
            sent.add(event);
            if (sent.size() == 1) throw new IllegalStateException("Unconfirmed terminal event");
        }, exits::add);
        assertThat(state.hasJournalOwnership()).isTrue();
        assertThatThrownBy(() -> state.bindJournalPublisher(initial, ignored -> false, sent::add, exits::add))
                .isInstanceOf(IllegalStateException.class);
        assertThat(state.tryTransition(QueryState.CANCELLED)).isTrue();
        var context = new QueryTerminalCleanup.Context("q", state, "cancelled");
        assertThatThrownBy(() -> journal.terminal(context)).hasMessage("Unconfirmed terminal event");
        journal.terminal(context);
        assertThat(sent).hasSize(2);
        assertThat(sent.get(1)).isSameAs(sent.get(0));
        assertThat(sent.get(0).state()).isEqualTo("CANCELLED");
        assertThat(exits).isEmpty();
        assertThat(local.latestQueryEvent("q")).isEmpty();
        assertThatThrownBy(() -> state.publishJournalTerminal(initial)).isInstanceOf(IllegalStateException.class);
        journal.close();
    }
}
