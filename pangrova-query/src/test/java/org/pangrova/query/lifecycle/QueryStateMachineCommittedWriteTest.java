package org.pangrova.query.lifecycle;

import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.error.QueryFailure;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The rows a write committed reach the status a client waits on, and only that status.
 *
 * <p>A client polling a finished query reads the same evidence the commit acted on. Interim statuses carry none
 * of it, because a write that has not committed yet has published no rows and reporting a partial total as if it
 * were final would let a caller act on a number the next report changes.</p>
 */
class QueryStateMachineCommittedWriteTest {

    @Test
    void evidenceReachesOnlyTheTerminalStatus() {
        var state = new QueryStateMachine();
        running(state);
        assertThat(state.status().committedWrite()).isNull();

        state.recordCommittedWrite(CommittedWrite.append(5));
        assertThat(state.committedWrite()).isEqualTo(CommittedWrite.append(5));
        assertThat(state.status().committedWrite())
                .as("a running query has not published its rows yet")
                .isNull();

        state.tryTransition(QueryState.FINISHING);
        state.tryTransition(QueryState.FINISHED);
        assertThat(state.status().committedWrite()).isEqualTo(CommittedWrite.append(5));
    }

    @Test
    void aRewriteKeepsItsAffectedCountAbsentThroughPublication() {
        var state = new QueryStateMachine();
        state.recordCommittedWrite(CommittedWrite.rewrite(64));
        running(state);
        state.tryTransition(QueryState.FINISHING);
        state.tryTransition(QueryState.FINISHED);

        CommittedWrite published = state.status().committedWrite();
        assertThat(published.rowsWritten()).isEqualTo(64L);
        assertThat(published.affectedRows())
                .as("survivors and rebuilt rows cannot prove how many rows left the table")
                .isNull();
    }

    @Test
    void aFailedQueryStillPublishesTheCommitItPerformed() {
        var state = new QueryStateMachine();
        state.recordCommittedWrite(CommittedWrite.append(2));
        assertThat(state.tryTransitionToFailed(new QueryFailure(
                "RESULT_DELIVERY_FAILED", "FlightException", "Client vanished mid-stream"))).isTrue();

        assertThat(state.status().committedWrite()).isEqualTo(CommittedWrite.append(2));
    }

    @Test
    void evidenceCannotBeRecordedAfterTheQueryTurnsTerminal() {
        var state = new QueryStateMachine();
        running(state);
        state.tryTransition(QueryState.FINISHING);
        state.tryTransition(QueryState.FINISHED);

        assertThatThrownBy(() -> state.recordCommittedWrite(CommittedWrite.append(1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("after the query reached");
    }

    private static void running(QueryStateMachine state) {
        // RUNNING is reachable only through the pre-execution states, so a test cannot skip the admission walk.
        assertThat(state.tryTransition(QueryState.PLANNING)).isTrue();
        assertThat(state.tryTransition(QueryState.SCHEDULING)).isTrue();
        assertThat(state.tryTransition(QueryState.RUNNING)).isTrue();
    }
}
