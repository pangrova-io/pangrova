package org.pangrova.common.client.enums;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.enums.ResultDisposition;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Pins the client-visible lifecycle vocabulary that every waiter branches on. */
class QueryLifecycleStateTest {

    @Test
    void everyConstantReportsItsNameAsTheWireValue() {
        for (QueryLifecycleState state : QueryLifecycleState.values()) {
            assertThat(state.wireValue()).isEqualTo(state.name());
        }
    }

    @Test
    void onlyTheThreeOutcomesEndTheLifecycle() {
        assertThat(QueryLifecycleState.terminalStates())
                .containsExactlyInAnyOrderElementsOf(Set.of(
                        QueryLifecycleState.FINISHED, QueryLifecycleState.FAILED, QueryLifecycleState.CANCELLED));
        assertThat(QueryLifecycleState.QUEUED.terminal()).isFalse();
        assertThat(QueryLifecycleState.FINISHING.terminal()).isFalse();
    }

    /** A waiter branches on three flags, so a state that contradicts them would hang or drop results. */
    @Test
    void stateFlagsStayCoherentAcrossTheCatalog() {
        for (QueryLifecycleState state : QueryLifecycleState.values()) {
            assertThat(state.unsuccessful())
                    .as("unsuccessful outcome of %s", state)
                    .isEqualTo(state.terminal() && state != QueryLifecycleState.FINISHED);
            if (state.terminal()) {
                assertThat(QueryLifecycleState.terminalStates())
                        .as("terminal catalog membership of %s", state)
                        .contains(state);
            } else {
                assertThat(QueryLifecycleState.terminalStates())
                        .as("terminal catalog membership of %s", state)
                        .doesNotContain(state);
            }
        }
        assertThat(QueryLifecycleState.QUEUED.streamReadable()).isFalse();
        assertThat(QueryLifecycleState.PLANNING.streamReadable()).isFalse();
        assertThat(QueryLifecycleState.SCHEDULING.streamReadable()).isFalse();
        assertThat(QueryLifecycleState.RUNNING.streamReadable()).isTrue();
        assertThat(QueryLifecycleState.FINISHING.streamReadable()).isTrue();
    }

    /** The wire contract is exact; a lowercase spelling is a peer defect, not a state to accept. */
    @Test
    void aStateOutsideTheContractResolvesToNothing() {
        assertThat(QueryLifecycleState.find("RUNNING")).contains(QueryLifecycleState.RUNNING);
        assertThat(QueryLifecycleState.find("running")).isEmpty();
        assertThat(QueryLifecycleState.find(null)).isEmpty();
        assertThatThrownBy(() -> QueryLifecycleState.require("PAUSED"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("PAUSED");
    }

    /** A DTO cannot carry a state this catalog rejects, so the typed read never fails. */
    @Test
    void everyConstructedResponseResolvesToItsReportedState() {
        for (QueryLifecycleState state : QueryLifecycleState.values()) {
            // PENDING is illegal once a query is terminal, so each branch uses its legal disposition.
            ResultDisposition disposition = state.terminal() ? ResultDisposition.NONE : ResultDisposition.PENDING;
            QueryStatusResponse status = QueryStatusResponse.of("q1", state.wireValue(), null, disposition, null);
            SubmitQueryResponse receipt = new SubmitQueryResponse("q1", state.wireValue(),
                    disposition, null, null);
            assertThat(status.lifecycleState()).isEqualTo(state);
            assertThat(receipt.lifecycleState()).isEqualTo(state);
            assertThat(status.lifecycleState().terminal()).isEqualTo(state.terminal());
        }
    }
}
