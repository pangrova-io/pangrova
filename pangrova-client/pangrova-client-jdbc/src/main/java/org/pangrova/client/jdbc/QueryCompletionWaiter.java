package org.pangrova.client.jdbc;

import org.pangrova.client.http.QueryExecution;
import org.pangrova.client.jdbc.exception.PangrovaSQLException;
import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.common.client.enums.QueryLifecycleState;
import org.pangrova.common.client.error.ErrorDetail;
import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.client.query.SubmitQueryResponse;

import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.util.Optional;

/**
 * Waits for a readable result stream or resultless completion, then for terminal outcome.
 *
 * Maps the owner-published query status to JDBC results and errors.
 */
final class QueryCompletionWaiter {

    private static final long MILLIS_PER_SECOND = 1000L;

    private QueryCompletionWaiter() {
    }

    /**
     * Resolves the actual server result: a readable stream or completed resultless query.
     * A streaming OUTPUT task may need its Flight stream consumed before it can finish.
     *
     * @param queryTimeoutSeconds JDBC query timeout; {@code 0} or less means no timeout
     * @return the result disposition, endpoint when streaming, and whether the query was terminal
     * @throws SQLTimeoutException if the timeout elapses first; the execution owner cancels the query
     * @throws SQLException        if the query fails or is cancelled server-side
     */
    static ReadyResult awaitResult(QueryExecution query, long deadlineMs,
                                               int queryTimeoutSeconds) throws SQLException {
        SubmitQueryResponse receipt = query.submission();
        String queryId = receipt.queryId();
        if (receipt.lifecycleState() == QueryLifecycleState.FAILED) {
            // The receipt contains no ErrorDetail. Preserve the owner's recorded failure.
            QueryStatusResponse status = awaitStatus(query, QueryWaitTarget.TERMINAL,
                    deadlineMs, queryTimeoutSeconds);
            if (status.lifecycleState() == QueryLifecycleState.FAILED) {
                throw failedQueryException(status, queryId);
            }
            throw new SQLException("Query failed, queryId=" + queryId);
        }
        ReadyResult immediate = checkImmediateResult(receipt, queryId);
        if (immediate != null) {
            return immediate;
        }
        while (true) {
            QueryStatusResponse status = awaitStatus(query, QueryWaitTarget.RESULT_OR_TERMINAL,
                    deadlineMs, queryTimeoutSeconds);
            ReadyResult result = handleReadableState(status, queryId);
            if (result != null) {
                return result;
            }
        }
    }

    static long deadlineFor(int queryTimeoutSeconds) {
        return queryTimeoutSeconds > 0
                ? System.currentTimeMillis() + queryTimeoutSeconds * MILLIS_PER_SECOND
                : Long.MAX_VALUE;
    }

    /** Checks the canonical terminal outcome after the Flight stream is drained. */
    static QueryStatusResponse awaitTerminalSuccess(QueryExecution query, long deadlineMs, int queryTimeoutSeconds)
            throws SQLException {
        String queryId = query.submission().queryId();
        while (true) {
            QueryStatusResponse status = awaitStatus(query, QueryWaitTarget.TERMINAL,
                    deadlineMs, queryTimeoutSeconds);
            QueryLifecycleState state = status.lifecycleState();
            if (state == QueryLifecycleState.FAILED) {
                throw failedQueryException(status, queryId);
            }
            if (state == QueryLifecycleState.CANCELLED) {
                throw JdbcExceptions.cancelled(queryId);
            }
            if (state == QueryLifecycleState.FINISHED) {
                return status;
            }
        }
    }

    static void awaitExportSuccess(QueryExecution query, long deadlineMs, int timeoutSeconds) throws SQLException {
        String id = query.submission().queryId();
        checkTimeout(id, deadlineMs, timeoutSeconds);
        var status = awaitTerminalSuccess(query, deadlineMs, timeoutSeconds);
        requireStreamSuccess(status, id);
        // A bounded owner long-poll may expire before physical drain. Keep the
        // original query identity and deadline across those observations.
        while (!Boolean.TRUE.equals(status.drained())) {
            if (status.drained() == null) throw new SQLException("Missing drain state, queryId=" + id);
            status = awaitStatus(query, QueryWaitTarget.DRAINED, deadlineMs, timeoutSeconds);
            requireStreamSuccess(status, id);
        }
        checkTimeout(id, deadlineMs, timeoutSeconds);
    }

    private static void requireStreamSuccess(QueryStatusResponse status, String id) throws SQLException {
        if (!id.equals(status.queryId()) || status.lifecycleState() != QueryLifecycleState.FINISHED
                || (status.resultDisposition() != ResultDisposition.STREAM
                    && status.resultDisposition() != ResultDisposition.UNAVAILABLE)) {
            throw new SQLException("Contradictory Arrow IPC query completion, queryId=" + id);
        }
    }

    /** A readable endpoint can be present in the submit response itself. */
    private static ReadyResult checkImmediateResult(SubmitQueryResponse response,
                                                      String queryId) throws SQLException {
        if (response.lifecycleState() == QueryLifecycleState.CANCELLED) {
            throw JdbcExceptions.cancelled(queryId);
        }
        if (response.resultDisposition() == ResultDisposition.STREAM && response.lifecycleState().streamReadable()) {
            return new ReadyResult(ResultDisposition.STREAM, response.resultEndpoint(),
                    response.lifecycleState() == QueryLifecycleState.FINISHED, Optional.empty());
        }
        if (response.resultDisposition() == ResultDisposition.NONE
                && response.lifecycleState() == QueryLifecycleState.FINISHED) {
            return new ReadyResult(ResultDisposition.NONE, null, true, Optional.empty());
        }
        return null;
    }

    static void checkTimeout(String queryId, long deadlineMs, int queryTimeoutSeconds) throws SQLTimeoutException {
        if (System.currentTimeMillis() >= deadlineMs) {
            // Only PangrovaStatement.runQuery owns automatic cancellation and its acknowledgement.
            // A second cancellation here could overwrite a real ACK with a later NOT_FOUND.
            throw JdbcExceptions.timeout("Query timed out after " + queryTimeoutSeconds
                    + "s, queryId=" + queryId, ClientFailureCode.QUERY_STATUS_DEADLINE_EXCEEDED, null);
        }
    }

    /**
     * Maps a status response onto either a readable endpoint or a failure.
     *
     * @return the result when readable, or {@code null} while still scheduling
     */
    private static ReadyResult handleReadableState(QueryStatusResponse status,
                                                     String queryId) throws SQLException {
        QueryLifecycleState state = status.lifecycleState();
        if (state == QueryLifecycleState.FAILED) {
            throw failedQueryException(status, queryId);
        }
        if (state == QueryLifecycleState.CANCELLED) {
            throw JdbcExceptions.cancelled(queryId);
        }
        return switch (status.resultDisposition()) {
            case STREAM -> state.streamReadable()
                    ? new ReadyResult(ResultDisposition.STREAM, status.resultEndpoint(),
                        state == QueryLifecycleState.FINISHED, Optional.empty())
                    : null;
            case NONE -> state == QueryLifecycleState.FINISHED
                    ? new ReadyResult(ResultDisposition.NONE, null, true, Optional.of(status))
                    : null;
            case UNAVAILABLE -> throw JdbcExceptions.failure(
                    "Query result is no longer available, queryId=" + queryId,
                    ClientFailureCode.RESULT_UNAVAILABLE, null);
            case PENDING -> null;
        };
    }

    /** Carries a terminal resultless status when observed directly, so its update count need not be fetched twice. */
    record ReadyResult(ResultDisposition disposition, ResultEndpoint endpoint, boolean terminal,
                       Optional<QueryStatusResponse> terminalStatus) {}

    /**
     * Keeps the Coordinator's domain code as data: {@code SQLException.getErrorCode()} is an integer
     * vendor code and Pangrova codes are strings, so callers read {@link PangrovaSQLException#errorCode()}.
     */
    private static SQLException failedQueryException(QueryStatusResponse status, String queryId) {
        ErrorDetail error = status.error();
        String errorMsg = error != null
                ? "[" + error.errorCode() + "] " + error.message()
                : "Query failed without error details";
        return new PangrovaSQLException("Query failed: " + errorMsg + ", queryId=" + queryId,
                "HY000", error == null ? null : error.errorCode(),
                error == null ? null : error.errorType());
    }

    private static QueryStatusResponse awaitStatus(QueryExecution query, QueryWaitTarget target,
            long deadlineMs, int timeoutSeconds) throws SQLException {
        String queryId = query.submission().queryId();
        checkTimeout(queryId, deadlineMs, timeoutSeconds);
        try {
            return query.awaitStatus(target, deadlineMs);
        } catch (PangrovaConnectionException failure) {
            Optional<ClientFailureCode> code = failure.failureCode();
            if (code.filter(ClientFailureCode.QUERY_STATUS_DEADLINE_EXCEEDED::equals).isPresent()) {
                throw JdbcExceptions.timeout("Query timed out after " + timeoutSeconds
                        + "s, queryId=" + queryId, ClientFailureCode.QUERY_STATUS_DEADLINE_EXCEEDED, failure);
            }
            if (code.filter(ClientFailureCode.CONNECTION_INTERRUPTED::equals).isPresent()) {
                throw JdbcExceptions.failure("Interrupted while waiting for query completion",
                        ClientFailureCode.CONNECTION_INTERRUPTED, failure);
            }
            throw failure;
        }
    }
}
