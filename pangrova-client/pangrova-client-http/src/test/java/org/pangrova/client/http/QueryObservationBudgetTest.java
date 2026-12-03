package org.pangrova.client.http;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.enums.CancelOutcome;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.ResultDisposition;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryObservationBudgetTest {
    @Test
    void cappedDiagnosticBudgetExpiresWithoutConsumingOrExtendingParentBudget() throws Exception {
        var parent = new QueryObservation(Duration.ofSeconds(5));
        var probe = parent.capped(Duration.ofMillis(300));
        assertThat(probe.deadlineEpochMillis()).isLessThan(parent.deadlineEpochMillis());
        assertThatThrownBy(() -> probe.await(new PendingQuery(), QueryWaitTarget.TERMINAL))
                .isInstanceOfSatisfying(PangrovaClientException.class,
                    failure -> assertThat(failure.errorCode()).isEqualTo("QUERY_STATUS_DEADLINE_EXCEEDED"));
        parent.checkActive();
    }

    @Test
    void longDiagnosticCapCannotExtendTheOriginalDeadline() throws Exception {
        var parent = new QueryObservation(Duration.ofMillis(300));
        var probe = parent.capped(Duration.ofSeconds(5));
        assertThat(probe.deadlineEpochMillis()).isLessThanOrEqualTo(parent.deadlineEpochMillis() + 1);
        assertThatThrownBy(() -> probe.await(new PendingQuery(), QueryWaitTarget.TERMINAL))
                .isInstanceOf(PangrovaClientException.class);
        assertThatThrownBy(parent::checkActive).isInstanceOf(PangrovaClientException.class);
        assertThatThrownBy(probe::checkActive).isInstanceOf(PangrovaClientException.class);
    }

    private static final class PendingQuery implements QueryExecution {
        @Override
        public SubmitQueryResponse submission() {
            return new SubmitQueryResponse("fixture", "RUNNING", ResultDisposition.PENDING, null, List.of());
        }

        @Override
        public QueryStatusResponse awaitStatus(QueryWaitTarget target, long deadlineEpochMillis) {
            assertThat(target).isEqualTo(QueryWaitTarget.TERMINAL);
            return QueryStatusResponse.of("fixture", "RUNNING", null, ResultDisposition.PENDING, null);
        }

        @Override
        public CancelOutcome cancel() {
            throw new AssertionError("Observation must not implicitly cancel");
        }
    }
}
