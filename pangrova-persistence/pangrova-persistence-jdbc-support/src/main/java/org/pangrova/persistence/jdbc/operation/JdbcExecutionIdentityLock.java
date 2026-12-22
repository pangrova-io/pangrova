package org.pangrova.persistence.jdbc.operation;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/** PostgreSQL transaction lock shared by authoritative admission, retirement and their durable observers. */
public final class JdbcExecutionIdentityLock {
    private static final int NAMESPACE = 0x5047414E;
    public static final String SQL =
            "SELECT pg_advisory_xact_lock(?, hashtext('execution_anchor'::regclass::oid::text || ':' || ?))";

    private static final String RETIRED = """
            SELECT NOT EXISTS (SELECT 1 FROM execution_anchor WHERE execution_id=?)
                AND NOT EXISTS (SELECT 1 FROM tenant_concurrency_queries WHERE query_id=? AND execution_bound)
            """;

    private JdbcExecutionIdentityLock() {}

    public static void bind(PreparedStatement statement, String executionId) throws SQLException {
        statement.setInt(1, NAMESPACE);
        statement.setString(2, executionId);
    }

    /** The caller owns the open transaction; the lock is released only at transaction completion. */
    public static void lock(Connection connection, String executionId) throws SQLException {
        if (connection.getAutoCommit()) throw new IllegalArgumentException("Execution identity requires a transaction");
        try (var statement = connection.prepareStatement(SQL)) {
            bind(statement, executionId);
            statement.execute();
        }
    }

    /** Observation only; callers making durable decisions hold the identity lock in the same transaction. */
    public static boolean isRetired(Connection connection, String executionId) throws SQLException {
        try (var statement = connection.prepareStatement(RETIRED)) {
            statement.setString(1, executionId);
            statement.setString(2, executionId);
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new SQLException("Missing query retirement result");
                return result.getBoolean(1);
            }
        }
    }
}
