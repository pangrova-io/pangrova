package org.pangrova.client.jdbc;

import org.pangrova.client.http.DatasetClient;
import org.pangrova.client.http.FileClient;
import org.pangrova.client.http.FileTransportConfig;
import org.pangrova.client.http.QueryDiagnosticsClient;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.client.http.StageImportClient;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.common.client.query.SqlSessionOpenRequest;
import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Array;
import java.sql.Blob;
import java.sql.CallableStatement;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Struct;
import java.util.Map;
import java.util.HashMap;
import java.util.Properties;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;

/**
 * JDBC Connection wrapping an {@link PangrovaRestClient}.
 * Pangrova has no explicit transactions: every statement is its own submission,
 * so auto-commit is always on and the transaction methods reject rather than no-op.
 */
public final class PangrovaConnection implements Connection {

    private static final int MAX_ROUTE_LENGTH = 4096;
    private static final Logger LOG = LoggerFactory.getLogger(PangrovaConnection.class);

    private final PangrovaRestClient restClient;
    // Each stateless submission borrows one immutable connection-local context.
    private Map<String, String> sessionDefaults;
    private final Set<Statement> statements = ConcurrentHashMap.newKeySet();
    private boolean releasing;
    private volatile boolean closed;
    private boolean resourcesReleased;
    private boolean autoCommit = true;
    private boolean readOnly;

    PangrovaConnection(PangrovaRestClient restClient, String catalog) {
        this.restClient = restClient;
        this.sessionDefaults = catalog == null || catalog.isEmpty() ? Map.of() : Map.of("catalog", catalog);
    }

    PangrovaRestClient restClient() {
        return restClient;
    }

    synchronized Map<String, String> sessionDefaults() throws SQLException {
        checkOpen();
        return sessionDefaults;
    }

    /** Called while the connection monitor is held. Null clears an explicit local default. */
    private void setSessionDefault(String property, String value) {
        var replacement = new HashMap<>(sessionDefaults);
        if (value == null) {
            replacement.remove(property);
        } else {
            replacement.put(property, value);
        }
        sessionDefaults = Map.copyOf(replacement);
    }

    /** Resolve a published Blob by stable row ID. An empty optional denotes SQL NULL. */
    public java.util.Optional<PangrovaMediaRef> mediaRef(String catalog, String schema, String table, String column,
            long version, long rowId) throws SQLException {
        checkOpen();
        return PangrovaMediaRef.resolve(this, catalog, schema, table, column, version, rowId);
    }

    /** Stream native catalog relations with this connection's credentials and Flight transport. */
    public org.pangrova.client.http.CatalogMetadataClient catalogMetadata() throws SQLException {
        checkOpen();
        return restClient.catalogMetadata();
    }

    /** Observe task profiles and history under this connection's credentials without claiming a result. */
    public QueryDiagnosticsClient queryDiagnostics() throws SQLException {
        checkOpen();
        return restClient.queryDiagnostics();
    }

    /** Reattach a signed submission using this connection's configured ingress and credentials. */
    public QueryExecution resumeQuery(SubmitQueryResponse receipt) throws SQLException {
        checkOpen();
        if (receipt == null || receipt.ownerEndpoint() == null || receipt.ownerEndpoint().routeTicket() == null
                || receipt.ownerEndpoint().routeTicket().isEmpty()
                || receipt.ownerEndpoint().routeTicket().length() > MAX_ROUTE_LENGTH
                || !receipt.ownerEndpoint().routeTicket().chars().allMatch(c -> c >= '!' && c <= '~')) {
            throw new SQLException("A signed query owner receipt is required", "22023");
        }
        try {
            if (!UUID.fromString(receipt.queryId()).toString().equals(receipt.queryId())) {
                throw new SQLException("A canonical query identity is required", "22023");
            }
            return restClient.resumeQuery(receipt);
        } catch (IllegalArgumentException invalid) {
            throw new SQLException("Invalid query owner receipt", "22023");
        }
    }

    /** Borrow the Dataset API, including native Arrow streams, under this connection's credentials. */
    public DatasetClient trainingDatasets() throws SQLException {
        checkOpen();
        return restClient.trainingDatasets();
    }

    /** Borrow the Stage import API under this connection's credentials. */
    public StageImportClient stageImports() throws SQLException {
        checkOpen();
        return restClient.stageImports();
    }

    /** Open a FILE scope using explicit Worker origins. Closing the connection retires remaining scopes. */
    public synchronized FileClient files(FileTransportConfig config) throws SQLException {
        checkOpen();
        return restClient.files(config);
    }

    /** Discover the current Coordinator's build and supported REST API range. */
    public org.pangrova.common.client.metadata.ServerInfo serverInfo() throws SQLException {
        checkOpen();
        try {
            return restClient.serverInfo();
        } catch (org.pangrova.common.client.exception.PangrovaClientException failure) {
            throw JdbcExceptions.toSqlException(failure);
        }
    }

    /** Opens a durable SQL session independently of this JDBC connection's lifetime. */
    public SqlSessionRevisionResponse openSqlSession(SqlSessionOpenRequest request, String idempotencyKey)
            throws SQLException {
        checkOpen();
        try {
            return restClient.openSqlSession(request, idempotencyKey);
        } catch (RuntimeException failure) {
            throw JdbcExceptions.toSqlException(failure);
        }
    }

    /** Observes the current active revision without selecting it for subsequent statements. */
    public SqlSessionRevisionResponse getSqlSession(UUID sessionId) throws SQLException {
        checkOpen();
        try {
            return restClient.getSqlSession(sessionId);
        } catch (RuntimeException failure) {
            throw JdbcExceptions.toSqlException(failure);
        }
    }

    /** Recovers the exact accepted SET assignment; this does not replay the SQL statement. */
    public SqlSessionRevisionResponse getSqlSessionReceipt(UUID sessionId, UUID queryId) throws SQLException {
        checkOpen();
        try {
            return restClient.getSqlSessionReceipt(sessionId, queryId);
        } catch (RuntimeException failure) {
            throw JdbcExceptions.toSqlException(failure);
        }
    }

    /** Explicitly closes the durable SQL session, not this JDBC connection. */
    public void closeSqlSession(UUID sessionId) throws SQLException {
        checkOpen();
        try {
            restClient.closeSqlSession(sessionId);
        } catch (RuntimeException failure) {
            throw JdbcExceptions.toSqlException(failure);
        }
    }

    @Override
    public synchronized Statement createStatement() throws SQLException {
        checkOpen();
        var statement = new PangrovaStatement(this);
        statements.add(statement);
        return statement;
    }

    @Override
    public void close() throws SQLException {
        List<Statement> owned;
        synchronized (this) {
            closed = true;
            if (resourcesReleased) return;
            if (releasing) {
                throw new SQLException("Connection close is in progress", "HY010");
            }
            releasing = true;
            owned = List.copyOf(statements);
        }
        try {
            SQLException failure = null;
            for (var statement : owned) {
                try {
                    // The HTTP owner must remain open until active statement cancellation is confirmed.
                    statement.cancel();
                    statement.close();
                } catch (SQLException cleanup) {
                    if (failure == null) failure = cleanup;
                    else failure.addSuppressed(cleanup);
                }
            }
            if (failure != null) throw failure;
            restClient.close();
            synchronized (this) {
                resourcesReleased = true;
            }
        } catch (RuntimeException failure) {
            throw new SQLException("Connection resource release failed; close can be retried", failure);
        } finally {
            synchronized (this) {
                releasing = false;
            }
        }
    }

    void statementClosed(Statement statement) {
        statements.remove(statement);
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void setAutoCommit(boolean autoCommit) throws SQLException {
        if (!autoCommit) {
            throw new SQLFeatureNotSupportedException(
                    "Pangrova does not support explicit transactions");
        }
        this.autoCommit = autoCommit;
    }

    @Override
    public boolean getAutoCommit() {
        return autoCommit;
    }

    @Override
    public synchronized String getCatalog() throws SQLException {
        checkOpen();
        return sessionDefaults.get("catalog");
    }

    @Override
    public synchronized void setCatalog(String catalog) throws SQLException {
        checkOpen();
        setSessionDefault("catalog", catalog);
    }

    private void checkOpen() throws SQLException {
        if (closed) {
            throw new SQLException("Connection is closed");
        }
    }

    // --- Unsupported operations ---

    @Override
    public synchronized PreparedStatement prepareStatement(String sql) throws SQLException {
        checkOpen();
        var statement = new PangrovaPreparedStatement(this, sql);
        statements.add(statement);
        return statement;
    }

    @Override
    public CallableStatement prepareCall(String sql) throws SQLException {
        throw new SQLFeatureNotSupportedException("prepareCall not supported");
    }

    @Override
    public String nativeSQL(String sql) { return sql; }

    @Override
    public void commit() throws SQLException {
        checkOpen();
        throw new SQLFeatureNotSupportedException(
                "Pangrova does not support explicit transactions; commit() is unavailable in auto-commit mode");
    }

    @Override
    public void rollback() throws SQLException {
        throw new SQLFeatureNotSupportedException(
                "Pangrova does not support rollback");
    }

    @Override
    public DatabaseMetaData getMetaData() throws SQLException {
        checkOpen();
        return new PangrovaDatabaseMetaData(this);
    }

    @Override
    public void setReadOnly(boolean readOnly) {
        this.readOnly = readOnly;
    }

    @Override
    public boolean isReadOnly() {
        return readOnly;
    }

    @Override
    public void setTransactionIsolation(int level) throws SQLException {
        throw new SQLFeatureNotSupportedException("setTransactionIsolation not supported");
    }

    @Override
    public int getTransactionIsolation() { return Connection.TRANSACTION_NONE; }

    @Override
    public SQLWarning getWarnings() { return null; }

    @Override
    public void clearWarnings() {}

    @Override
    public Statement createStatement(int resultSetType, int resultSetConcurrency) throws SQLException {
        requireResultSetMode(resultSetType, resultSetConcurrency, ResultSet.CLOSE_CURSORS_AT_COMMIT);
        return createStatement();
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int resultSetType,
            int resultSetConcurrency) throws SQLException {
        requireResultSetMode(resultSetType, resultSetConcurrency, ResultSet.CLOSE_CURSORS_AT_COMMIT);
        return prepareStatement(sql);
    }

    @Override
    public CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency) throws SQLException {
        throw new SQLFeatureNotSupportedException("prepareCall not supported");
    }

    @Override
    public Map<String, Class<?>> getTypeMap() throws SQLException {
        throw new SQLFeatureNotSupportedException("getTypeMap not supported");
    }

    @Override
    public void setTypeMap(Map<String, Class<?>> map) throws SQLException {
        throw new SQLFeatureNotSupportedException("setTypeMap not supported");
    }

    @Override
    public void setHoldability(int holdability) throws SQLException {
        checkOpen();
        requireResultSetMode(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY, holdability);
    }

    @Override
    public int getHoldability() throws SQLException {
        checkOpen();
        return ResultSet.CLOSE_CURSORS_AT_COMMIT;
    }

    @Override
    public Savepoint setSavepoint() throws SQLException {
        throw new SQLFeatureNotSupportedException("setSavepoint not supported");
    }

    @Override
    public Savepoint setSavepoint(String name) throws SQLException {
        throw new SQLFeatureNotSupportedException("setSavepoint not supported");
    }

    @Override
    public void rollback(Savepoint savepoint) throws SQLException {
        throw new SQLFeatureNotSupportedException("rollback not supported");
    }

    @Override
    public void releaseSavepoint(Savepoint savepoint) throws SQLException {
        throw new SQLFeatureNotSupportedException("releaseSavepoint not supported");
    }

    @Override
    public Statement createStatement(int resultSetType, int resultSetConcurrency,
            int resultSetHoldability) throws SQLException {
        requireResultSetMode(resultSetType, resultSetConcurrency, resultSetHoldability);
        return createStatement();
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency,
            int resultSetHoldability) throws SQLException {
        requireResultSetMode(resultSetType, resultSetConcurrency, resultSetHoldability);
        return prepareStatement(sql);
    }

    private void requireResultSetMode(int type, int concurrency, int holdability) throws SQLException {
        checkOpen();
        if (type != ResultSet.TYPE_FORWARD_ONLY || concurrency != ResultSet.CONCUR_READ_ONLY
                || holdability != ResultSet.CLOSE_CURSORS_AT_COMMIT) {
            throw new SQLFeatureNotSupportedException("Only forward-only, read-only results with close-at-commit "
                    + "holdability are supported");
        }
    }

    @Override
    public CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency,
            int resultSetHoldability) throws SQLException {
        throw new SQLFeatureNotSupportedException("prepareCall not supported");
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int autoGeneratedKeys) throws SQLException {
        checkOpen();
        PangrovaStatement.requireNoGeneratedKeys(autoGeneratedKeys);
        return prepareStatement(sql);
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int[] columnIndexes) throws SQLException {
        checkOpen();
        throw new SQLFeatureNotSupportedException("Generated keys are not supported");
    }

    @Override
    public PreparedStatement prepareStatement(String sql, String[] columnNames) throws SQLException {
        checkOpen();
        throw new SQLFeatureNotSupportedException("Generated keys are not supported");
    }

    @Override
    public Clob createClob() throws SQLException {
        throw new SQLFeatureNotSupportedException("createClob not supported");
    }

    @Override
    public Blob createBlob() throws SQLException {
        throw new SQLFeatureNotSupportedException("createBlob not supported");
    }

    @Override
    public NClob createNClob() throws SQLException {
        throw new SQLFeatureNotSupportedException("createNClob not supported");
    }

    @Override
    public SQLXML createSQLXML() throws SQLException {
        throw new SQLFeatureNotSupportedException("createSQLXML not supported");
    }

    @Override
    public boolean isValid(int timeout) {
        if (closed) {
            return false;
        }
        try {
            restClient.ping(timeout > 0 ? timeout : 5);
            return true;
        } catch (Exception e) {
            LOG.debug("event=connection_validity_check_failed error={}", e.getMessage());
            return false;
        }
    }

    @Override
    public synchronized void setClientInfo(String name, String value) throws SQLClientInfoException {
        if (name == null) throw new SQLClientInfoException("Client info name must not be null", Map.of());
        try {
            checkOpen();
        } catch (SQLException e) {
            throw new SQLClientInfoException("Connection is closed", Map.of());
        }
        setSessionDefault(name, value);
    }

    @Override
    public synchronized void setClientInfo(Properties properties) throws SQLClientInfoException {
        try {
            checkOpen();
        } catch (SQLException e) {
            throw new SQLClientInfoException("Connection is closed", Map.of());
        }
        if (properties == null) return;
        for (var entry : properties.entrySet()) {
            setSessionDefault(String.valueOf(entry.getKey()),
                    entry.getValue() == null ? null : String.valueOf(entry.getValue()));
        }
    }

    @Override
    public synchronized String getClientInfo(String name) throws SQLException {
        checkOpen();
        return sessionDefaults.get(name);
    }

    @Override
    public synchronized Properties getClientInfo() throws SQLException {
        checkOpen();
        var result = new Properties();
        sessionDefaults.forEach(result::setProperty);
        return result;
    }

    @Override
    public synchronized Array createArrayOf(String typeName, Object[] elements) throws SQLException {
        checkOpen();
        return JdbcArrayParameter.createArray(typeName, elements);
    }

    @Override
    public Struct createStruct(String typeName, Object[] attributes) throws SQLException {
        throw new SQLFeatureNotSupportedException("createStruct not supported");
    }

    @Override
    public synchronized void setSchema(String schema) throws SQLException {
        checkOpen();
        setSessionDefault("schema", schema);
    }

    @Override
    public synchronized String getSchema() throws SQLException {
        checkOpen();
        return sessionDefaults.get("schema");
    }

    @Override
    public void abort(Executor executor) throws SQLException {
        close();
    }

    @Override
    public void setNetworkTimeout(Executor executor, int milliseconds) throws SQLException {
        throw new SQLFeatureNotSupportedException("setNetworkTimeout not supported");
    }

    @Override
    public int getNetworkTimeout() { return 0; }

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
}
