package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.protocol.v2.TaskAttemptId;

/** Associate observed worker events with the SQL statement that produced the JDBC rows. */
record OriginalIndexQueryEvidence(long startedNanos, SubmitQueryResponse submission) {
    boolean includes(long receivedNanos, TaskAttemptId attempt) {
        return receivedNanos - startedNanos >= 0 && submission.queryId().equals(attempt.getQueryOrJobId());
    }
}
