package org.pangrova.client.jdbc;

import org.pangrova.common.client.enums.CancelOutcome;
import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.common.client.query.SqlSessionSelection;
import org.pangrova.common.client.query.SqlSessionIdempotencyKeys;
import org.pangrova.common.client.query.SubmitQueryResponse;

import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.client.jdbc.exception.QueryCancelledException;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.transport.client.ResultCursor;
import org.pangrova.transport.client.exception.TransportException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.channels.WritableByteChannel;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLWarning;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;

import static org.pangrova.client.jdbc.JdbcExceptions.toSqlException;

/**
 * JDBC Statement that submits queries via {@link PangrovaRestClient},
 * polls for completion, fetches Arrow results, and wraps them in {@link PangrovaResultSet}.
 */
public final class PangrovaStatement implements java.sql.Statement {

    private static final Logger LOG = LoggerFactory.getLogger(PangrovaStatement.class);

    private final PangrovaConnection connection;
    private volatile boolean closed;
    // The future belongs to one invocation, including the interval before submit returns its ID.
    private final AtomicReference<CompletableFuture<QueryExecution>> submission = new AtomicReference<>();
    private int queryTimeoutSeconds;
    private int fetchSize;
    private ResultSet currentResultSet;
    private int currentUpdateCount = -1;
    private boolean affectedRowCountUnknown;
    private volatile SubmitQueryResponse lastAcceptedSubmission;

    private final AtomicReference<QueryExecution> currentQuery = new AtomicReference<>();

    PangrovaStatement(PangrovaConnection connection) {
        this.connection = connection;
    }

    @Override
    public ResultSet executeQuery(String sql) throws SQLException {
        return executeQuerySql(() -> sql, this, this::beginStateless);
    }

    /** Bound and plain JDBC queries share the same submission, deadline and cancellation owner. */
    ResultSet executeBoundQuery(String sql, Map<Integer, Object> parameters, java.sql.Statement producer)
            throws SQLException {
        return executeQuerySql(() -> SqlParameterSubstitutor.substitute(sql, parameters), producer,
                this::beginStateless);
    }

    /** Executes a selected session read with explicit overrides and a stable caller-retained key. */
    public ResultSet executeSessionQuery(String sql, SqlSessionSelection selection,
            Map<String, String> overrides, String idempotencyKey) throws SQLException {
        return executeQuerySql(() -> sql, this, selected(selection, overrides, idempotencyKey));
    }

    ResultSet executeBoundSessionQuery(String sql, Map<Integer, Object> parameters, java.sql.Statement producer,
            SqlSessionSelection selection, Map<String, String> overrides, String idempotencyKey) throws SQLException {
        return executeQuerySql(() -> SqlParameterSubstitutor.substitute(sql, parameters), producer,
                selected(selection, overrides, idempotencyKey));
    }

    /**
     * Executes a query once and streams Arrow IPC to a caller-owned draft.
     * Publish the draft only on successful return after EOF, terminal success and physical drain.
     */
    public long exportArrowIpc(String sql, WritableByteChannel output) throws SQLException {
        return export(() -> sql, this::beginStateless, output);
    }

    /** Export with an explicit session revision and caller-retained idempotency key. */
    public long exportSessionArrowIpc(String sql, SqlSessionSelection selection, Map<String, String> overrides,
            String idempotencyKey, WritableByteChannel output) throws SQLException {
        return export(() -> sql, selected(selection, overrides, idempotencyKey), output);
    }

    long exportBoundArrowIpc(String sql, Map<Integer, Object> parameters, WritableByteChannel output)
            throws SQLException {
        return export(() -> SqlParameterSubstitutor.substitute(sql, parameters), this::beginStateless, output);
    }

    long exportBoundSessionArrowIpc(String sql, Map<Integer, Object> parameters, SqlSessionSelection selection,
            Map<String, String> overrides, String idempotencyKey, WritableByteChannel output) throws SQLException {
        return export(() -> SqlParameterSubstitutor.substitute(sql, parameters),
                selected(selection, overrides, idempotencyKey), output);
    }

    private long export(SqlText sql, QueryStarter starter, WritableByteChannel output) throws SQLException {
        checkOpen();
        if (output == null || !output.isOpen()) throw new SQLException("An open Arrow IPC output is required", "HY009");
        return executeOwned(sql, starter, (client, query, deadlineMs, ready) -> {
            String queryId = query.submission().queryId();
            if (ready.disposition() != ResultDisposition.STREAM) {
                throw new SQLException("Query does not return a result set, queryId=" + queryId);
            }
            long rows;
            try {
                rows = client.exportArrowIpc(ready.endpoint(), deadlineMs, output);
            } catch (TransportException failure) {
                throw resultFailure(failure, queryId, queryTimeoutSeconds);
            }
            QueryCompletionWaiter.awaitExportSuccess(query, deadlineMs, queryTimeoutSeconds);
            checkOpen();
            return rows;
        });
    }

    /** The exact accepted query receipt, if this statement received one during its latest execution. */
    public java.util.Optional<SubmitQueryResponse> lastAcceptedSubmission() {
        return java.util.Optional.ofNullable(lastAcceptedSubmission);
    }

    private ResultSet executeQuerySql(SqlText sql, java.sql.Statement producer, QueryStarter starter)
            throws SQLException {
        return executeOwned(sql, starter, (client, query, deadlineMs, ready) ->
                fetchQueryResult(client, query, deadlineMs, producer, ready));
    }

    /** All JDBC execution forms borrow the same statement owner and resolve typed parameters before submission. */
    private <T> T executeOwned(SqlText sql, QueryStarter starter, QueryOperation<T> operation) throws SQLException {
        checkOpen();
        acquireExecution();
        try {
            String rendered = sql.render();
            closeCurrentResultSet();
            currentUpdateCount = -1;
            affectedRowCountUnknown = false;
            return runQuery(rendered, starter, operation);
        } catch (SQLException e) {
            throw e;
        } catch (Exception e) {
            throw toSqlException(e);
        } finally {
            releaseExecution();
        }
    }

    private <T> T runQuery(String sql, QueryStarter starter, QueryOperation<T> operation) throws Exception {
        if (currentQuery.get() != null) {
            throw new SQLException("Previous query cancellation is unresolved; call cancel before executing", "HY010");
        }
        PangrovaRestClient client = connection.restClient();
        long deadlineMs = QueryCompletionWaiter.deadlineFor(queryTimeoutSeconds);
        lastAcceptedSubmission = null;
        QueryExecution query = starter.begin(client, sql);
        lastAcceptedSubmission = query.submission();
        currentQuery.set(query);
        submission.get().complete(query);
        LOG.debug("Submitted query queryId={}", query.submission().queryId());
        try {
            var ready = QueryCompletionWaiter.awaitResult(query, deadlineMs, queryTimeoutSeconds);
            T result = operation.execute(client, query, deadlineMs, ready);
            if (currentResultSet == null) currentQuery.compareAndSet(query, null);
            return result;
        } catch (QueryCancelledException cancelled) {
            currentQuery.compareAndSet(query, null);
            throw cancelled;
        } catch (Exception failure) {
            cancelOnFailure(query, failure);
            throw failure;
        }
    }

    private void acquireExecution() throws SQLException {
        if (!submission.compareAndSet(null, new CompletableFuture<>())) {
            throw new SQLException("Statement execution is still owned", "HY010");
        }
        try {
            checkOpen();
        } catch (SQLException failure) {
            releaseExecution();
            throw failure;
        }
    }

    private void releaseExecution() {
        var completed = submission.getAndSet(null);
        // Also unblock a cancel waiting on an unsuccessful or unconfirmed submission.
        completed.complete(null);
    }

    private QueryExecution beginStateless(PangrovaRestClient client, String sql) throws SQLException {
        return client.beginQuery(sql, connection.sessionDefaults());
    }

    private static QueryStarter selected(SqlSessionSelection selection, Map<String, String> overrides,
            String idempotencyKey) throws SQLException {
        try {
            java.util.Objects.requireNonNull(selection, "SQL session selection");
            var properties = overrides == null ? Map.<String, String>of() : Map.copyOf(overrides);
            var key = SqlSessionIdempotencyKeys.requireValid(idempotencyKey);
            return (client, sql) -> client.beginSessionQuery(sql, properties, selection, key);
        } catch (RuntimeException invalid) {
            throw JdbcExceptions.toSqlException(invalid);
        }
    }

    @FunctionalInterface
    private interface SqlText {
        String render() throws SQLException;
    }

    @FunctionalInterface
    private interface QueryStarter {
        QueryExecution begin(PangrovaRestClient client, String sql) throws SQLException;
    }

    @FunctionalInterface
    private interface QueryOperation<T> {
        T execute(PangrovaRestClient client, QueryExecution query, long deadlineMs,
                  QueryCompletionWaiter.ReadyResult ready) throws Exception;
    }

    private ResultSet fetchQueryResult(PangrovaRestClient client, QueryExecution query,
                                       long deadlineMs, java.sql.Statement producer,
                                       QueryCompletionWaiter.ReadyResult ready) throws Exception {
        String queryId = query.submission().queryId();
        if (ready.disposition() != ResultDisposition.STREAM) {
            throw new SQLException("Query does not return a result set, queryId=" + queryId);
        }
        int timeoutSeconds = queryTimeoutSeconds;
        ResultCursor cursor;
        try {
            cursor = client.openResult(ready.endpoint(), deadlineMs);
        } catch (TransportException failure) {
            throw resultFailure(failure, queryId, timeoutSeconds);
        }
        try {
            checkOpen();
            var result = new PangrovaResultSet(cursor, producer, new PangrovaResultSet.Completion() {
                @Override
                public void finish() throws SQLException {
                    QueryCompletionWaiter.checkTimeout(queryId, deadlineMs, timeoutSeconds);
                    if (!ready.terminal()) {
                        try {
                            QueryCompletionWaiter.awaitTerminalSuccess(query, deadlineMs, timeoutSeconds);
                        } catch (QueryCancelledException cancelled) {
                            currentQuery.compareAndSet(query, null);
                            throw cancelled;
                        } catch (PangrovaClientException failure) {
                            throw toSqlException(failure);
                        }
                    }
                    currentQuery.compareAndSet(query, null);
                }

                @Override
                public void abandon() throws SQLException {
                    cancelOwnedQuery(query);
                }

                @Override
                public SQLException translate(TransportException failure) {
                    return resultFailure(failure, queryId, timeoutSeconds);
                }
            });
            currentResultSet = result;
            if (ready.terminal()) currentQuery.compareAndSet(query, null);
            return result;
        } catch (SQLException | RuntimeException failure) {
            try {
                cursor.close();
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private static SQLException resultFailure(TransportException failure, String queryId, int timeoutSeconds) {
        if (failure.transportErrorCode().equals(ClientFailureCode.TRANSPORT_QUERY_DEADLINE_EXCEEDED.code())) {
            return JdbcExceptions.timeout("Query timed out after " + timeoutSeconds
                    + "s while reading results, queryId=" + queryId,
                    ClientFailureCode.TRANSPORT_QUERY_DEADLINE_EXCEEDED, failure);
        }
        return JdbcExceptions.transportFailure(failure);
    }

    private void cancelOnFailure(QueryExecution query, Exception failure) {
        try {
            cancelOwnedQuery(query);
        } catch (SQLException cleanup) {
            // Keep the exact query identity for explicit retry and preserve the primary error.
            failure.addSuppressed(cleanup);
            LOG.debug("event=cancel_on_disconnect_failed queryId={}", query.submission().queryId(), cleanup);
        }
    }



    @Override
    public void close() throws SQLException {
        if (submission.get() != null) {
            throw new SQLException("Statement execution has not drained; cancel and retry close", "HY010");
        }
        closed = true;
        if (currentQuery.get() != null) {
            cancel();
        }
        closeCurrentResultSet();
        connection.statementClosed(this);
    }

    private void closeCurrentResultSet() throws SQLException {
        if (currentResultSet != null && !currentResultSet.isClosed()) {
            currentResultSet.close();
        }
        currentResultSet = null;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    // --- Internal helpers ---

    private void checkOpen() throws SQLException {
        if (closed || connection.isClosed()) {
            throw new SQLException("Statement is closed");
        }
    }

    // --- execute / executeUpdate ---

    @Override
    public boolean execute(String sql) throws SQLException {
        return executeSql(() -> sql, this, this::beginStateless);
    }

    boolean executeBound(String sql, Map<Integer, Object> parameters, java.sql.Statement producer)
            throws SQLException {
        return executeSql(() -> SqlParameterSubstitutor.substitute(sql, parameters), producer, this::beginStateless);
    }

    /** Executes one selected session statement using ordinary JDBC result and cancellation ownership. */
    public boolean executeSession(String sql, SqlSessionSelection selection,
            Map<String, String> overrides, String idempotencyKey) throws SQLException {
        return executeSql(() -> sql, this, selected(selection, overrides, idempotencyKey));
    }

    boolean executeBoundSession(String sql, Map<Integer, Object> parameters, java.sql.Statement producer,
            SqlSessionSelection selection, Map<String, String> overrides, String idempotencyKey) throws SQLException {
        return executeSql(() -> SqlParameterSubstitutor.substitute(sql, parameters), producer,
                selected(selection, overrides, idempotencyKey));
    }

    private boolean executeSql(SqlText sql, java.sql.Statement producer, QueryStarter starter) throws SQLException {
        return executeOwned(sql, starter, (client, query, deadlineMs, ready) -> {
            if (ready.disposition() == ResultDisposition.STREAM) {
                fetchQueryResult(client, query, deadlineMs, producer, ready);
                return true;
            }
            currentUpdateCount = fetchUpdateCount(query, deadlineMs, ready);
            return false;
        });
    }

    @Override
    public int executeUpdate(String sql) throws SQLException {
        return executeUpdateSql(() -> sql, this::beginStateless);
    }

    int executeBoundUpdate(String sql, Map<Integer, Object> parameters) throws SQLException {
        return executeUpdateSql(() -> SqlParameterSubstitutor.substitute(sql, parameters), this::beginStateless);
    }

    /** Executes a resultless selected session statement; rejects result streams exactly like executeUpdate. */
    public int executeSessionUpdate(String sql, SqlSessionSelection selection,
            Map<String, String> overrides, String idempotencyKey) throws SQLException {
        return executeUpdateSql(() -> sql, selected(selection, overrides, idempotencyKey));
    }

    int executeBoundSessionUpdate(String sql, Map<Integer, Object> parameters, SqlSessionSelection selection,
            Map<String, String> overrides, String idempotencyKey) throws SQLException {
        return executeUpdateSql(() -> SqlParameterSubstitutor.substitute(sql, parameters),
                selected(selection, overrides, idempotencyKey));
    }

    private int executeUpdateSql(SqlText sql, QueryStarter starter) throws SQLException {
        return executeOwned(sql, starter, (client, query, deadlineMs, ready) -> {
            int count = fetchUpdateCount(query, deadlineMs, ready);
            currentUpdateCount = count;
            return count;
        });
    }

    private int fetchUpdateCount(QueryExecution query, long deadlineMs,
                                 QueryCompletionWaiter.ReadyResult ready) throws SQLException {
        String queryId = query.submission().queryId();
        if (ready.disposition() != ResultDisposition.NONE) {
            throw new SQLException("Query returns a result set, queryId=" + queryId);
        }
        QueryStatusResponse status = ready.terminalStatus().isPresent()
                ? ready.terminalStatus().get()
                : QueryCompletionWaiter.awaitTerminalSuccess(query, deadlineMs, queryTimeoutSeconds);
        if (status.resultDisposition() != ResultDisposition.NONE) {
            throw new SQLException("Query returns a result set, queryId=" + queryId);
        }
        Long affectedRows = status.stats() == null ? null : status.stats().affectedRows();
        if (affectedRows != null) {
            if (affectedRows < 0 || affectedRows > Integer.MAX_VALUE) {
                throw new SQLException(
                        "Affected row count exceeds JDBC int range, queryId=" + queryId);
            }
            return affectedRows.intValue();
        }
        // JDBC requires an int; the server's absent statistic cannot prove zero affected rows.
        affectedRowCountUnknown = true;
        return 0;
    }

    static void requireNoGeneratedKeys(int autoGeneratedKeys) throws SQLException {
        if (autoGeneratedKeys == RETURN_GENERATED_KEYS) {
            throw new SQLFeatureNotSupportedException("Generated keys are not supported");
        }
        if (autoGeneratedKeys != NO_GENERATED_KEYS) {
            throw new SQLException("Invalid generated-keys option", "HY092");
        }
    }

    private static void requireNonNegative(int value, String name) throws SQLException {
        if (value < 0) {
            throw new SQLException(name + " must be non-negative", "HY092");
        }
    }

    // --- Statement options ---
    @Override public int getMaxFieldSize() throws SQLException {
        checkOpen();
        return 0;
    }
    @Override public void setMaxFieldSize(int max) throws SQLException {
        checkOpen();
        requireNonNegative(max, "Maximum field size");
        if (max != 0) throw new SQLFeatureNotSupportedException("Maximum field size is not supported");
    }
    @Override public int getMaxRows() throws SQLException {
        checkOpen();
        return 0;
    }
    @Override public void setMaxRows(int max) throws SQLException {
        checkOpen();
        requireNonNegative(max, "Maximum rows");
        if (max != 0) throw new SQLFeatureNotSupportedException("Maximum rows is not supported; use SQL LIMIT");
    }
    @Override public void setEscapeProcessing(boolean enable) {}
    @Override public int getQueryTimeout() throws SQLException {
        checkOpen();
        return queryTimeoutSeconds;
    }
    @Override public void setQueryTimeout(int seconds) throws SQLException {
        checkOpen();
        requireNonNegative(seconds, "Query timeout");
        this.queryTimeoutSeconds = seconds;
    }
    @Override public void cancel() throws SQLException {
        var pending = submission.get();
        QueryExecution query;
        if (pending == null) {
            query = currentQuery.get();
        } else {
            try {
                query = pending.get();
                if (query == null) throw new SQLException("Query submission did not return a confirmed identity");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new SQLException("Interrupted waiting for the query identity to cancel", interrupted);
            } catch (ExecutionException failure) {
                throw new SQLException("Could not resolve the query identity to cancel", failure.getCause());
            }
        }
        if (query != null) cancelOwnedQuery(query);
    }

    private void cancelOwnedQuery(QueryExecution query) throws SQLException {
        if (query != currentQuery.get()) return;
        String queryId = query.submission().queryId();
        boolean interrupted = Thread.interrupted();
        try {
            CancelOutcome outcome = query.cancel();
            if (outcome == CancelOutcome.NOT_FOUND) {
                throw new SQLException("Coordinator did not find active query queryId=" + queryId);
            }
            // The cancellation receipt retires the exact logical owner. Physical drain has its own evidence.
            currentQuery.compareAndSet(query, null);
        } catch (SQLException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new SQLException("Failed to cancel query queryId=" + queryId, failure);
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
    @Override public SQLWarning getWarnings() throws SQLException {
        checkOpen();
        // SQLWarning is caller-mutable; expose a fresh warning from driver-owned state.
        return affectedRowCountUnknown
                ? new SQLWarning("Server did not report an affected-row count; JDBC returned zero", "01000")
                : null;
    }
    @Override public void clearWarnings() throws SQLException {
        checkOpen();
        affectedRowCountUnknown = false;
    }
    @Override public void setCursorName(String name) throws SQLException { throw unsupported(); }
    @Override public ResultSet getResultSet() throws SQLException {
        checkOpen();
        return currentResultSet;
    }
    @Override public int getUpdateCount() throws SQLException {
        checkOpen();
        return currentUpdateCount;
    }
    @Override
    public boolean getMoreResults() throws SQLException {
        checkOpen();
        closeCurrentResultSet();
        currentUpdateCount = -1;
        return false;
    }
    @Override public void setFetchDirection(int direction) throws SQLException {
        checkOpen();
        if (direction != ResultSet.FETCH_FORWARD) {
            throw new SQLFeatureNotSupportedException("Only forward fetch direction is supported");
        }
    }
    @Override public int getFetchDirection() throws SQLException {
        checkOpen();
        return ResultSet.FETCH_FORWARD;
    }
    @Override public void setFetchSize(int rows) throws SQLException {
        checkOpen();
        requireNonNegative(rows, "Fetch size");
        this.fetchSize = rows;
    }
    @Override public int getFetchSize() throws SQLException {
        checkOpen();
        return fetchSize;
    }
    @Override public int getResultSetConcurrency() { return ResultSet.CONCUR_READ_ONLY; }
    @Override public int getResultSetType() { return ResultSet.TYPE_FORWARD_ONLY; }
    @Override public void addBatch(String sql) throws SQLException { throw unsupported(); }
    @Override public void clearBatch() throws SQLException { throw unsupported(); }
    @Override public int[] executeBatch() throws SQLException { throw unsupported(); }
    @Override public Connection getConnection() throws SQLException {
        checkOpen();
        return connection;
    }
    @Override public boolean getMoreResults(int current) throws SQLException {
        checkOpen();
        if (current == KEEP_CURRENT_RESULT) {
            throw new SQLFeatureNotSupportedException("Multiple open results are not supported");
        }
        if (current != CLOSE_CURRENT_RESULT && current != CLOSE_ALL_RESULTS) {
            throw new SQLException("Invalid result disposition option", "HY092");
        }
        return getMoreResults();
    }
    @Override public ResultSet getGeneratedKeys() throws SQLException { throw unsupported(); }
    @Override public int executeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
        checkOpen();
        requireNoGeneratedKeys(autoGeneratedKeys);
        return executeUpdate(sql);
    }
    @Override public int executeUpdate(String sql, int[] columnIndexes) throws SQLException { throw unsupported(); }
    @Override public int executeUpdate(String sql, String[] columnNames) throws SQLException { throw unsupported(); }
    @Override public boolean execute(String sql, int autoGeneratedKeys) throws SQLException {
        checkOpen();
        requireNoGeneratedKeys(autoGeneratedKeys);
        return execute(sql);
    }
    @Override public boolean execute(String sql, int[] columnIndexes) throws SQLException { throw unsupported(); }
    @Override public boolean execute(String sql, String[] columnNames) throws SQLException { throw unsupported(); }
    @Override public int getResultSetHoldability() { return ResultSet.CLOSE_CURSORS_AT_COMMIT; }
    @Override public boolean isPoolable() { return false; }
    @Override public void setPoolable(boolean poolable) {}
    @Override public void closeOnCompletion() throws SQLException {
        checkOpen();
        throw new SQLFeatureNotSupportedException("Automatic statement close on completion is not supported");
    }
    @Override public boolean isCloseOnCompletion() throws SQLException {
        checkOpen();
        return false;
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
        if (iface.isInstance(this)) {
            return iface.cast(this);
        }
        throw new SQLException("Cannot unwrap to " + iface.getName());
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
        return iface.isInstance(this);
    }

    private static SQLFeatureNotSupportedException unsupported() {
        return new SQLFeatureNotSupportedException("Operation not supported by PangrovaStatement");
    }
}
