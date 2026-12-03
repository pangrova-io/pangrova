package org.pangrova.client.jdbc;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual HTTP failures and response races; identity ownership, not remote execution-drain proof. */
class PangrovaStatementCancelIdentityTest {
    @Test
    void cancelWaitsForIdentityWhenPostReachedServerButReplyHasNotArrived() throws Exception {
        try (var peer = new StatementCancellationPeer()) {
            var query = peer.query("submitted-awaiting-response", null);
            try (var response = query.blockSubmission()) {
                var execution = peer.executeAsync();
                assertThat(response.entered.await(5, TimeUnit.SECONDS)).isTrue();
                var cancel = peer.cancelAsync();
                assertThatThrownBy(() -> cancel.get(200, TimeUnit.MILLISECONDS))
                        .isInstanceOf(java.util.concurrent.TimeoutException.class);
                response.close();
                cancel.get(5, TimeUnit.SECONDS);
                assertThat(query.lastCancelled.get()).isEqualTo(query.id);
                assertThat((Throwable) execution.get(5, TimeUnit.SECONDS))
                        .isInstanceOf(SQLException.class).hasMessageContaining("cancelled");
            }
        }
    }

    @Test
    void selectedSessionCancellationWaitsForTheExactAcceptedQueryIdentity() throws Exception {
        try (var peer = new StatementCancellationPeer()) {
            var query = peer.query("selected-awaiting-response", null);
            var selected = new org.pangrova.common.client.query.SqlSessionSelection(java.util.UUID.randomUUID(), 3);
            try (var response = query.blockSubmission()) {
                var execution = peer.executeSessionAsync(selected, "selected-key");
                assertThat(response.entered.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(query.submittedRequest.get().sqlSession()).isEqualTo(selected);
                assertThat(query.submittedKey).hasValue("selected-key");
                var cancel = peer.cancelAsync();
                assertThatThrownBy(() -> cancel.get(200, TimeUnit.MILLISECONDS))
                        .isInstanceOf(java.util.concurrent.TimeoutException.class);
                response.close();
                cancel.get(5, TimeUnit.SECONDS);
                assertThat(query.lastCancelled).hasValue(query.id);
                assertThat((Throwable) execution.get(5, TimeUnit.SECONDS)).isInstanceOf(SQLException.class)
                        .hasMessageContaining("cancelled");
                assertThat(peer.statement().lastAcceptedSubmission()).get()
                        .extracting(org.pangrova.common.client.query.SubmitQueryResponse::queryId)
                        .isEqualTo(query.id);
                assertThat(peer.submissions()).isEqualTo(1);
            }
        }
    }

    @Test
    void unconfirmedSubmissionCannotBeReportedAsSuccessfullyCancelled() throws Exception {
        try (var peer = new StatementCancellationPeer()) {
            var query = peer.query("unconfirmed-submission", null);
            query.submissionFailure.set(new StatementCancellationPeer.Reply(503,
                    "{\"error_code\":\"UNAVAILABLE\",\"message\":\"unconfirmed\"}"));
            try (var response = query.blockSubmission()) {
                var execution = peer.executeAsync();
                assertThat(response.entered.await(5, TimeUnit.SECONDS)).isTrue();
                var cancel = peer.cancelAsync();
                assertThatThrownBy(() -> cancel.get(200, TimeUnit.MILLISECONDS))
                        .isInstanceOf(java.util.concurrent.TimeoutException.class);
                response.close();
                assertThatThrownBy(() -> cancel.get(5, TimeUnit.SECONDS)).hasRootCauseInstanceOf(SQLException.class)
                        .hasStackTraceContaining("confirmed identity");
                assertThat((Throwable) execution.get(5, TimeUnit.SECONDS)).isInstanceOf(SQLException.class);
                assertThat(query.cancelRequests.get()).isZero();
            }
        }
    }

    @Test
    void failedRpcRetainsIdentityForExplicitRetry() throws Exception {
        retryAfterRejectedReply(new StatementCancellationPeer.Reply(403,
                "{\"error_code\":\"FORBIDDEN\",\"message\":\"cancel denied\"}"));
    }

    @Test
    void malformedAcknowledgementRetainsIdentityForExplicitRetry() throws Exception {
        retryAfterRejectedReply(new StatementCancellationPeer.Reply(202, "{\"outcome\":\"CANCEL_ACCEPTED\"}"));
    }

    @Test
    void notFoundCannotRetireAnActiveIdentity() throws Exception {
        retryAfterRejectedReply(StatementCancellationPeer.absent("query-retry"));
    }

    private static void retryAfterRejectedReply(StatementCancellationPeer.Reply response) throws Exception {
        try (var peer = new StatementCancellationPeer()) {
            var query = peer.query("query-retry", null);
            query.replies.add(response);
            var execution = peer.executeAsync();
            assertThat(query.polled.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> peer.statement().cancel()).isInstanceOf(SQLException.class)
                    .hasMessageContaining(query.id);
            assertThat(query.cancelRequests.get()).isEqualTo(1);
            peer.statement().cancel();
            assertThat(query.cancelRequests.get()).isGreaterThanOrEqualTo(2);
            assertThat(query.lastCancelled.get()).isEqualTo(query.id);
            assertThat((Throwable) execution.get(5, TimeUnit.SECONDS)).isInstanceOf(SQLException.class)
                    .hasMessageContaining("cancelled");
        }
    }

    @Test
    void responseForOldQueryCannotClearANewerActiveIdentity() throws Exception {
        try (var peer = new StatementCancellationPeer()) {
            var oldQuery = peer.query("query-old", null);
            var first = peer.executeAsync();
            assertThat(oldQuery.polled.await(5, TimeUnit.SECONDS)).isTrue();
            try (var response = oldQuery.blockCancel()) {
                var oldCancel = peer.cancelAsync();
                assertThat(response.entered.await(5, TimeUnit.SECONDS)).isTrue();
                oldQuery.state.set("CANCELLED");
                assertThat((Throwable) first.get(5, TimeUnit.SECONDS)).isInstanceOf(SQLException.class)
                        .hasMessageContaining("cancelled");
                assertThat(oldQuery.cancelRequests).hasValue(1);
                var newQuery = peer.query("query-new", null);
                var second = peer.executeAsync();
                assertThat(newQuery.polled.await(5, TimeUnit.SECONDS)).isTrue();
                response.close();
                assertThat(oldCancel.get(5, TimeUnit.SECONDS)).isNull();
                peer.statement().cancel();
                assertThat(newQuery.cancelRequests.get()).isGreaterThanOrEqualTo(1);
                assertThat(newQuery.lastCancelled.get()).isEqualTo(newQuery.id);
                assertThat((Throwable) second.get(5, TimeUnit.SECONDS)).isInstanceOf(SQLException.class)
                        .hasMessageContaining("cancelled");
            }
        }
    }
}
