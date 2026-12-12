package org.pangrova.client.jdbc.exception;

import org.pangrova.common.client.enums.ClientFailureCode;

import java.sql.SQLException;

/**
 * A cancellation confirmed by the Coordinator that owns the query.
 *
 * <p>The SQLSTATE comes from {@code JdbcExceptions}, so a caller sees the same family whether the
 * cancellation was reported by the server or detected locally.</p>
 */
public final class QueryCancelledException extends SQLException implements PangrovaSqlFailure {
    private static final long serialVersionUID = 1L;

    public QueryCancelledException(String queryId, String sqlState) {
        super("Query was cancelled, queryId=" + queryId, sqlState);
    }

    @Override
    public String errorCode() {
        return ClientFailureCode.QUERY_CANCELLED.code();
    }

    @Override
    public String errorType() {
        return null;
    }
}
