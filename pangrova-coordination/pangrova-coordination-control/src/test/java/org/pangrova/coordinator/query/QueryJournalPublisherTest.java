package org.pangrova.coordinator.query;

import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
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
    void onlyTheOriginalAuthorityReceivesTheSameTerminalEventAfterUncertainty() {
        var local = new InMemoryQueryStateJournal();
        var journal = new QueryJournalLifecycle(local);
        var state = new QueryStateMachine();
        var sent = new ArrayList<QueryStateEvent>();
        var initial = admitted("q");
        assertThatThrownBy(() -> state.bindJournalPublisher(initial, sent::add))
                .isInstanceOf(IllegalStateException.class);
        state.bindJournalGrant(new ExecutionAnchor("q", "c", "inc", 1, Instant.EPOCH, Instant.EPOCH.plusSeconds(30)));
        assertThatThrownBy(() -> state.bindJournalPublisher(admitted("other"), sent::add))
                .isInstanceOf(IllegalStateException.class);
        assertThat(state.hasJournalOwnership()).isFalse();
        state.bindJournalPublisher(initial, event -> {
            sent.add(event);
            if (sent.size() == 1) throw new IllegalStateException("Unconfirmed terminal event");
        });
        assertThat(state.hasJournalOwnership()).isTrue();
        assertThatThrownBy(() -> state.bindJournalPublisher(initial, sent::add))
                .isInstanceOf(IllegalStateException.class);
        assertThat(state.tryTransition(QueryState.CANCELLED)).isTrue();
        var context = new QueryTerminalCleanup.Context("q", state, "cancelled");
        assertThatThrownBy(() -> journal.terminal(context)).hasMessage("Unconfirmed terminal event");
        journal.terminal(context);
        assertThat(sent).hasSize(2);
        assertThat(sent.get(1)).isSameAs(sent.get(0));
        assertThat(sent.get(0).state()).isEqualTo("CANCELLED");
        assertThat(local.latestQueryEvent("q")).isEmpty();
        assertThatThrownBy(() -> state.publishJournalTerminal(initial)).isInstanceOf(IllegalStateException.class);
        journal.close();
    }
}
