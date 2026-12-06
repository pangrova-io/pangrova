package org.pangrova.client.http;

import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.client.query.SqlSessionSelection;
import org.pangrova.transport.client.DetachedResult;
import org.pangrova.transport.client.DetachableResultCursor;

import java.util.Map;

/** Query operations used by interactive and programmatic clients. The HTTP client owns its connections. */
public interface QueryClient {
    QueryExecution beginQuery(String sql, Map<String, String> sessionProperties);

    /** Begins one explicitly selected revision using a caller-retained key; never silently falls back. */
    default QueryExecution beginSessionQuery(String sql, Map<String, String> overrides,
            SqlSessionSelection selection, String idempotencyKey) {
        throw new UnsupportedOperationException("Explicit SQL session query is unavailable");
    }

    /**
     * Opens a single-consumer result within the caller's absolute deadline. The caller owns the
     * cursor. Closing it before committed EOF cancels the attempt; detaching it keeps the
     * unconsumed remainder on the producer for a later {@link #resumeResult}.
     */
    DetachableResultCursor openResult(ResultEndpoint endpoint, long deadlineEpochMs);

    /** Resumes a detached attempt within the producer's retention window, else fails. */
    DetachableResultCursor resumeResult(DetachedResult authority);
}
