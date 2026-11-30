package org.pangrova.query.api.lifecycle;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.submission.QuerySubmissionResult;

import java.util.Optional;

/** Named query submission, observation and cancellation; does not expose engine configuration or journal writes. */
@Internal
public interface AcceptedQueryControl {
    QuerySubmissionResult submitQuery(String queryId, String sql, QuerySession session, QueryAcceptanceRequest request);
    Optional<QueryState> getQueryState(String queryId);
    boolean cancelQuery(String queryId);
}
