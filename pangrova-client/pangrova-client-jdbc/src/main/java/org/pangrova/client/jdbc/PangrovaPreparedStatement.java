package org.pangrova.client.jdbc;

import org.pangrova.common.client.query.SqlSessionSelection;
import org.pangrova.common.client.query.SubmitQueryResponse;

import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.net.URL;
import java.nio.channels.WritableByteChannel;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.Date;
import java.sql.NClob;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Time;
import java.sql.Timestamp;
import java.util.Calendar;
import java.util.Map;
import java.util.TreeMap;

/**
 * JDBC PreparedStatement implementation for Pangrova.
 *
 * <p>Binds parameters client-side and inlines them into the SQL text before
 * submitting to the coordinator. This approach avoids requiring server-side
 * prepared statement support while providing BI tool compatibility.</p>
 *
 * <p>Parameter markers ({@code ?}) are replaced positionally with their
 * bound literal values using SQL-safe escaping.</p>
 */
public final class PangrovaPreparedStatement implements PreparedStatement {

    private final PangrovaStatement delegate;
    private final PangrovaConnection connection;
    private final String originalSql;
    private final int parameterCount;
    private final Map<Integer, Object> parameters = new TreeMap<>();

    /** The target type and width a caller declared for a parameter, which a bound value cannot express. */
    private final Map<Integer, Integer> declaredTypes = new TreeMap<>();
    private final Map<Integer, Integer> declaredWidths = new TreeMap<>();

    PangrovaPreparedStatement(PangrovaConnection connection, String sql) {
        this.connection = connection;
        this.delegate = new PangrovaStatement(connection);
        this.originalSql = sql;
        this.parameterCount = countPlaceholders(sql);
    }

    @Override
    public ResultSet executeQuery() throws SQLException {
        checkOpen();
        return delegate.executeBoundQuery(originalSql, parameters, this);
    }

    /** Executes the existing parameterized read path with explicit durable session selection. */
    public ResultSet executeSessionQuery(SqlSessionSelection selection, Map<String, String> overrides,
            String idempotencyKey) throws SQLException {
        checkOpen();
        return delegate.executeBoundSessionQuery(originalSql, parameters, this, selection, overrides, idempotencyKey);
    }

    /** Streams this bound query to a caller-owned IPC draft, confirmed only on successful return. */
    public long exportArrowIpc(WritableByteChannel output) throws SQLException {
        checkOpen();
        return delegate.exportBoundArrowIpc(originalSql, parameters, output);
    }

    /** Streams this bound query with an explicit durable SQL session selection. */
    public long exportSessionArrowIpc(SqlSessionSelection selection, Map<String, String> overrides,
            String idempotencyKey, WritableByteChannel output) throws SQLException {
        checkOpen();
        return delegate.exportBoundSessionArrowIpc(
                originalSql, parameters, selection, overrides, idempotencyKey, output);
    }

    /** The exact accepted receipt of the latest execution, if received. */
    public java.util.Optional<SubmitQueryResponse> lastAcceptedSubmission() {
        return delegate.lastAcceptedSubmission();
    }

    @Override
    public int executeUpdate() throws SQLException {
        checkOpen();
        return delegate.executeBoundUpdate(originalSql, parameters);
    }

    @Override
    public boolean execute() throws SQLException {
        checkOpen();
        return delegate.executeBound(originalSql, parameters, this);
    }

    /** Executes a resultless statement with the existing explicit SQL session authority. */
    public int executeSessionUpdate(SqlSessionSelection selection, Map<String, String> overrides,
            String idempotencyKey) throws SQLException {
        checkOpen();
        return delegate.executeBoundSessionUpdate(originalSql, parameters, selection, overrides, idempotencyKey);
    }

    /** Executes a statement with explicit SQL session selection and ordinary JDBC result-kind semantics. */
    public boolean executeSession(SqlSessionSelection selection, Map<String, String> overrides,
            String idempotencyKey) throws SQLException {
        checkOpen();
        return delegate.executeBoundSession(originalSql, parameters, this, selection, overrides, idempotencyKey);
    }

    @Override
    public void clearParameters() throws SQLException {
        checkOpen();
        parameters.clear();
        declaredTypes.clear();
        declaredWidths.clear();
    }

    @Override
    public void setNull(int parameterIndex, int sqlType) throws SQLException {
        JdbcTargetType.normalize(null, sqlType);
        declare(parameterIndex, sqlType, 0);
        bind(parameterIndex, null);
    }

    @Override
    public void setBoolean(int parameterIndex, boolean x) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setByte(int parameterIndex, byte x) throws SQLException {
        bind(parameterIndex, (int) x);
    }

    @Override
    public void setShort(int parameterIndex, short x) throws SQLException {
        bind(parameterIndex, (int) x);
    }

    @Override
    public void setInt(int parameterIndex, int x) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setLong(int parameterIndex, long x) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setFloat(int parameterIndex, float x) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setDouble(int parameterIndex, double x) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setBigDecimal(int parameterIndex, BigDecimal x) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setString(int parameterIndex, String x) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setDate(int parameterIndex, Date x) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setTime(int parameterIndex, Time x) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setTimestamp(int parameterIndex, Timestamp x) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setObject(int parameterIndex, Object x) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType) throws SQLException {
        Object normalized = JdbcTargetType.normalize(x, targetSqlType);
        declare(parameterIndex, targetSqlType, 0);
        bind(parameterIndex, normalized);
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType, int scaleOrLength) throws SQLException {
        Object normalized = JdbcTargetType.normalize(x, targetSqlType);
        declare(parameterIndex, targetSqlType, scaleOrLength);
        bind(parameterIndex, normalized);
    }

    @Override
    public void addBatch() throws SQLException {
        throw new SQLFeatureNotSupportedException("addBatch not supported");
    }

    @Override
    public ResultSetMetaData getMetaData() throws SQLException {
        checkOpen();
        ResultSet current = delegate.getResultSet();
        return current != null ? current.getMetaData() : null;
    }

    @Override
    public ParameterMetaData getParameterMetaData() throws SQLException {
        checkOpen();
        return new PangrovaParameterMetaData(parameterCount, parameters, declaredTypes, declaredWidths);
    }

    @Override
    public void close() throws SQLException {
        delegate.close();
        parameters.clear();
        declaredTypes.clear();
        declaredWidths.clear();
        connection.statementClosed(this);
    }

    @Override
    public boolean isClosed() {
        return delegate.isClosed();
    }

    @Override
    public void setQueryTimeout(int seconds) throws SQLException {
        delegate.setQueryTimeout(seconds);
    }

    @Override
    public int getQueryTimeout() throws SQLException {
        return delegate.getQueryTimeout();
    }

    @Override
    public Connection getConnection() throws SQLException {
        checkOpen();
        return delegate.getConnection();
    }

    // --- Unsupported setters ---

    @Override
    public void setBytes(int parameterIndex, byte[] x) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x, int length) throws SQLException {
        throw new SQLFeatureNotSupportedException("setAsciiStream not supported");
    }

    @Override
    @SuppressWarnings("deprecation")
    public void setUnicodeStream(int parameterIndex, InputStream x, int length) throws SQLException {
        throw new SQLFeatureNotSupportedException("setUnicodeStream not supported");
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x, int length) throws SQLException {
        throw new SQLFeatureNotSupportedException("setBinaryStream not supported");
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader, int length) throws SQLException {
        throw new SQLFeatureNotSupportedException("setCharacterStream not supported");
    }

    @Override
    public void setRef(int parameterIndex, Ref x) throws SQLException {
        throw new SQLFeatureNotSupportedException("setRef not supported");
    }

    @Override
    public void setBlob(int parameterIndex, Blob x) throws SQLException {
        throw new SQLFeatureNotSupportedException("setBlob not supported");
    }

    @Override
    public void setClob(int parameterIndex, Clob x) throws SQLException {
        throw new SQLFeatureNotSupportedException("setClob not supported");
    }

    @Override
    public void setArray(int parameterIndex, Array x) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setDate(int parameterIndex, Date x, Calendar cal) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setTime(int parameterIndex, Time x, Calendar cal) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setTimestamp(int parameterIndex, Timestamp x, Calendar cal) throws SQLException {
        bind(parameterIndex, x);
    }

    @Override
    public void setNull(int parameterIndex, int sqlType, String typeName) throws SQLException {
        declare(parameterIndex, sqlType, 0);
        bind(parameterIndex, null);
    }

    @Override
    public void setURL(int parameterIndex, URL x) throws SQLException {
        throw new SQLFeatureNotSupportedException("setURL not supported");
    }

    @Override
    public void setRowId(int parameterIndex, RowId x) throws SQLException {
        throw new SQLFeatureNotSupportedException("setRowId not supported");
    }

    @Override
    public void setNString(int parameterIndex, String value) throws SQLException {
        bind(parameterIndex, value);
    }

    @Override
    public void setNCharacterStream(int parameterIndex, Reader value, long length) throws SQLException {
        throw new SQLFeatureNotSupportedException("setNCharacterStream not supported");
    }

    @Override
    public void setNClob(int parameterIndex, NClob value) throws SQLException {
        throw new SQLFeatureNotSupportedException("setNClob not supported");
    }

    @Override
    public void setClob(int parameterIndex, Reader reader, long length) throws SQLException {
        throw new SQLFeatureNotSupportedException("setClob not supported");
    }

    @Override
    public void setBlob(int parameterIndex, InputStream inputStream, long length) throws SQLException {
        throw new SQLFeatureNotSupportedException("setBlob not supported");
    }

    @Override
    public void setNClob(int parameterIndex, Reader reader, long length) throws SQLException {
        throw new SQLFeatureNotSupportedException("setNClob not supported");
    }

    @Override
    public void setSQLXML(int parameterIndex, SQLXML xmlObject) throws SQLException {
        throw new SQLFeatureNotSupportedException("setSQLXML not supported");
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x, long length) throws SQLException {
        throw new SQLFeatureNotSupportedException("setAsciiStream not supported");
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x, long length) throws SQLException {
        throw new SQLFeatureNotSupportedException("setBinaryStream not supported");
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader, long length) throws SQLException {
        throw new SQLFeatureNotSupportedException("setCharacterStream not supported");
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x) throws SQLException {
        throw new SQLFeatureNotSupportedException("setAsciiStream not supported");
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x) throws SQLException {
        throw new SQLFeatureNotSupportedException("setBinaryStream not supported");
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader) throws SQLException {
        throw new SQLFeatureNotSupportedException("setCharacterStream not supported");
    }

    @Override
    public void setNCharacterStream(int parameterIndex, Reader value) throws SQLException {
        throw new SQLFeatureNotSupportedException("setNCharacterStream not supported");
    }

    @Override
    public void setClob(int parameterIndex, Reader reader) throws SQLException {
        throw new SQLFeatureNotSupportedException("setClob not supported");
    }

    @Override
    public void setBlob(int parameterIndex, InputStream inputStream) throws SQLException {
        throw new SQLFeatureNotSupportedException("setBlob not supported");
    }

    @Override
    public void setNClob(int parameterIndex, Reader reader) throws SQLException {
        throw new SQLFeatureNotSupportedException("setNClob not supported");
    }

    // --- Statement interface methods ---

    @Override public ResultSet executeQuery(String sql) throws SQLException { throw unsupported(); }
    @Override public int executeUpdate(String sql) throws SQLException { throw unsupported(); }
    @Override public boolean execute(String sql) throws SQLException { throw unsupported(); }
    @Override public int getMaxFieldSize() throws SQLException { return delegate.getMaxFieldSize(); }
    @Override public void setMaxFieldSize(int max) throws SQLException { delegate.setMaxFieldSize(max); }
    @Override public int getMaxRows() throws SQLException { return delegate.getMaxRows(); }
    @Override public void setMaxRows(int max) throws SQLException { delegate.setMaxRows(max); }
    @Override public void setEscapeProcessing(boolean enable) {}
    @Override public void cancel() throws SQLException { delegate.cancel(); }
    @Override public SQLWarning getWarnings() throws SQLException { return delegate.getWarnings(); }
    @Override public void clearWarnings() throws SQLException { delegate.clearWarnings(); }
    @Override public void setCursorName(String name) throws SQLException { throw unsupported(); }
    @Override public ResultSet getResultSet() throws SQLException {
        checkOpen();
        return delegate.getResultSet();
    }
    @Override public int getUpdateCount() throws SQLException { return delegate.getUpdateCount(); }
    @Override public boolean getMoreResults() throws SQLException { return delegate.getMoreResults(); }
    @Override public void setFetchDirection(int direction) throws SQLException { delegate.setFetchDirection(direction); }
    @Override public int getFetchDirection() throws SQLException { return delegate.getFetchDirection(); }
    @Override public void setFetchSize(int rows) throws SQLException { delegate.setFetchSize(rows); }
    @Override public int getFetchSize() throws SQLException { return delegate.getFetchSize(); }
    @Override public int getResultSetConcurrency() { return ResultSet.CONCUR_READ_ONLY; }
    @Override public int getResultSetType() { return ResultSet.TYPE_FORWARD_ONLY; }
    @Override public void addBatch(String sql) throws SQLException { throw unsupported(); }
    @Override public void clearBatch() throws SQLException { throw unsupported(); }
    @Override public int[] executeBatch() throws SQLException { throw unsupported(); }
    @Override public boolean getMoreResults(int current) throws SQLException { return delegate.getMoreResults(current); }
    @Override public ResultSet getGeneratedKeys() throws SQLException { throw unsupported(); }
    @Override public int executeUpdate(String sql, int autoGeneratedKeys) throws SQLException { throw unsupported(); }
    @Override public int executeUpdate(String sql, int[] columnIndexes) throws SQLException { throw unsupported(); }
    @Override public int executeUpdate(String sql, String[] columnNames) throws SQLException { throw unsupported(); }
    @Override public boolean execute(String sql, int autoGeneratedKeys) throws SQLException { throw unsupported(); }
    @Override public boolean execute(String sql, int[] columnIndexes) throws SQLException { throw unsupported(); }
    @Override public boolean execute(String sql, String[] columnNames) throws SQLException { throw unsupported(); }
    @Override public int getResultSetHoldability() { return ResultSet.CLOSE_CURSORS_AT_COMMIT; }
    @Override public boolean isPoolable() { return false; }
    @Override public void setPoolable(boolean poolable) {}
    @Override public void closeOnCompletion() throws SQLException { delegate.closeOnCompletion(); }
    @Override public boolean isCloseOnCompletion() throws SQLException { return delegate.isCloseOnCompletion(); }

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

    /**
     * Substitutes parameter markers with their bound literal values.
     * Returns the final SQL string ready for execution.
     */
    String substituteParameters() throws SQLException {
        checkOpen();
        return SqlParameterSubstitutor.substitute(originalSql, parameters);
    }

    /**
     * Counts the number of parameter placeholders in a SQL string,
     * ignoring question marks inside single-quoted string literals and double-quoted identifiers.
     */
    static int countPlaceholders(String sql) {
        return SqlParameterSubstitutor.countPlaceholders(sql);
    }

    private void checkOpen() throws SQLException {
        if (delegate.isClosed()) {
            throw new SQLException("PreparedStatement is closed");
        }
    }

    /** Records the type a caller declared, which parameter metadata reports for a SQL null. */
    private void declare(int parameterIndex, int sqlType, int width) {
        declaredTypes.put(parameterIndex, sqlType);
        if (width > 0) {
            declaredWidths.put(parameterIndex, width);
        }
    }

    private void bind(int parameterIndex, Object value) throws SQLException {
        checkOpen();
        if (parameterIndex < 1 || parameterIndex > parameterCount) {
            throw new SQLException("Parameter index out of range: " + parameterIndex
                    + " (parameter count: " + parameterCount + ")", "07009");
        }
        Object bound = value instanceof Array array ? JdbcArrayParameter.capture(array) : value;
        parameters.put(parameterIndex, bound instanceof byte[] bytes ? bytes.clone() : bound);
    }

    private static SQLFeatureNotSupportedException unsupported() {
        return new SQLFeatureNotSupportedException("Operation not supported on PreparedStatement");
    }
}
