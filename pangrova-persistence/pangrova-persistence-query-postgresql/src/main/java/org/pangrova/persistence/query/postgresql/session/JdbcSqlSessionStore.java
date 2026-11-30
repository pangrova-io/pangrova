package org.pangrova.persistence.query.postgresql.session;

import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.query.api.session.SqlSessionException;
import org.pangrova.query.api.session.SqlSessionProperties;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.session.SqlSessionStore;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

/** One PostgreSQL head and immutable assignment receipts; no process-local session cache. */
public final class JdbcSqlSessionStore implements SqlSessionStore {
    private static final String OPEN = """
            WITH t AS (SELECT clock_timestamp() AS now)
            INSERT INTO sql_sessions(session_id, tenant_id, principal, current_revision, opened_at, expires_at)
            SELECT ?, ?, ?, 0, t.now, t.now + (? * interval '1 millisecond') FROM t RETURNING expires_at
            """;
    private static final String LOCK_HEAD = """
            SELECT current_revision, expires_at, closed_at IS NOT NULL AS closed,
                   closed_at IS NULL AND expires_at > clock_timestamp() AS active
            FROM sql_sessions WHERE session_id = ? AND tenant_id = ? AND principal = ? FOR UPDATE
            """;
    private static final String CURRENT = """
            SELECT s.current_revision, s.expires_at, s.closed_at IS NULL
                   AND s.expires_at > clock_timestamp() AS active, r.properties
            FROM sql_sessions s JOIN sql_session_revisions r ON r.session_id = s.session_id
                 AND r.revision = s.current_revision
            WHERE s.session_id = ? AND s.tenant_id = ? AND s.principal = ?
            """;
    private static final String READ_REVISION = """
            SELECT properties FROM sql_session_revisions WHERE session_id = ? AND revision = ?
            """;
    private static final String READ_MUTATION = """
            SELECT revision, properties, property_name, property_value
            FROM sql_session_revisions WHERE session_id = ? AND operation_id = ?
            """;
    private static final String APPEND = """
            INSERT INTO sql_session_revisions(session_id, revision, properties, operation_id,
                                              property_name, property_value)
            VALUES (?, ?, ?::jsonb, ?, ?, ?)
            """;
    private static final String ADVANCE = """
            UPDATE sql_sessions SET current_revision = ?
            WHERE session_id = ? AND tenant_id = ? AND principal = ? AND current_revision = ?
            """;
    private static final String CLOSE = """
            UPDATE sql_sessions SET closed_at = clock_timestamp()
            WHERE session_id = ? AND tenant_id = ? AND principal = ? AND closed_at IS NULL
            """;

    private final DataSource dataSource;

    public JdbcSqlSessionStore(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "data source");
    }

    @Override
    public SqlSessionState open(SqlSessionState.Owner owner, Map<String, String> properties, Duration lifetime) {
        Objects.requireNonNull(owner, "owner");
        SqlSessionStore.requireLifetime(lifetime);
        var validated = SqlSessionProperties.copy(properties);
        UUID id = UUID.randomUUID();
        return transaction(connection -> {
            Instant expiresAt;
            try (var statement = connection.prepareStatement(OPEN)) {
                scope(statement, 1, id, owner);
                statement.setLong(4, lifetime.toMillis());
                try (var rows = statement.executeQuery()) {
                    if (!rows.next()) throw new IllegalStateException("SQL session creation did not return its expiry");
                    expiresAt = instant(rows);
                }
            }
            var selection = new SqlSessionState.Selection(id, 0);
            append(connection, selection, validated, null);
            return new SqlSessionState(owner, selection, validated, expiresAt);
        });
    }

    @Override
    public SqlSessionState current(SqlSessionState.Owner owner, SqlSessionState.Selection expected) {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(expected, "expected revision");
        try (var connection = dataSource.getConnection();
             var statement = connection.prepareStatement(CURRENT)) {
            scope(statement, 1, expected.sessionId(), owner);
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || !rows.getBoolean("active")) throw unavailable();
                if (rows.getLong("current_revision") != expected.revision()) throw revisionConflict();
                return new SqlSessionState(owner, expected, properties(rows), instant(rows));
            }
        } catch (SQLException failure) {
            throw failed(failure);
        }
    }

    @Override
    public SqlSessionState set(SqlSessionState.Owner owner, SqlSessionState.Mutation mutation) {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(mutation, "mutation");
        var expected = mutation.expected();
        return transaction(connection -> {
            Head head = lock(connection, expected.sessionId(), owner);
            var previous = replay(connection, owner, mutation, head.expiresAt());
            if (previous != null) return previous;
            if (!head.active()) throw unavailable();
            if (head.revision() != expected.revision()) throw revisionConflict();
            if (head.revision() == SqlSessionState.MAX_REVISION) {
                throw new SqlSessionException(SqlSessionException.Reason.REVISION_LIMIT);
            }
            var next = new SqlSessionState.Selection(expected.sessionId(), head.revision() + 1);
            Map<String, String> replacement = new HashMap<>(readRevision(connection, expected));
            replacement.put(mutation.property(), mutation.value());
            var validated = SqlSessionProperties.copy(replacement);
            append(connection, next, validated, mutation);
            try (var update = connection.prepareStatement(ADVANCE)) {
                update.setLong(1, next.revision());
                scope(update, 2, next.sessionId(), owner);
                update.setLong(5, expected.revision());
                if (update.executeUpdate() != 1) throw revisionConflict();
            }
            return new SqlSessionState(owner, next, validated, head.expiresAt());
        });
    }

    @Override
    public void close(SqlSessionState.Owner owner, UUID sessionId) {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(sessionId, "session ID");
        transaction(connection -> {
            Head head = lock(connection, sessionId, owner);
            if (!head.closed()) {
                try (var statement = connection.prepareStatement(CLOSE)) {
                    scope(statement, 1, sessionId, owner);
                    if (statement.executeUpdate() != 1) {
                        throw new IllegalStateException("SQL session closure did not affect exactly one head");
                    }
                }
            }
            return null;
        });
    }

    private static Head lock(Connection connection, UUID id, SqlSessionState.Owner owner) throws SQLException {
        try (var statement = connection.prepareStatement(LOCK_HEAD)) {
            scope(statement, 1, id, owner);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw unavailable();
                return new Head(rows.getLong("current_revision"), instant(rows),
                        rows.getBoolean("closed"), rows.getBoolean("active"));
            }
        }
    }

    private static SqlSessionState replay(Connection connection, SqlSessionState.Owner owner,
            SqlSessionState.Mutation mutation, Instant expiresAt) throws SQLException {
        try (var statement = connection.prepareStatement(READ_MUTATION)) {
            statement.setObject(1, mutation.expected().sessionId());
            statement.setString(2, mutation.operationId());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return null;
                long revision = rows.getLong("revision");
                if (revision - 1 != mutation.expected().revision()
                        || !mutation.property().equals(rows.getString("property_name"))
                        || !mutation.value().equals(rows.getString("property_value"))) {
                    throw new SqlSessionException(SqlSessionException.Reason.MUTATION_CONFLICT);
                }
                return new SqlSessionState(owner,
                        new SqlSessionState.Selection(mutation.expected().sessionId(), revision),
                        properties(rows), expiresAt);
            }
        }
    }

    private static Map<String, String> readRevision(Connection connection, SqlSessionState.Selection selection)
            throws SQLException {
        try (var statement = connection.prepareStatement(READ_REVISION)) {
            statement.setObject(1, selection.sessionId());
            statement.setLong(2, selection.revision());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("SQL session head revision is absent");
                return properties(rows);
            }
        }
    }

    private static void append(Connection connection, SqlSessionState.Selection selection,
            Map<String, String> properties, SqlSessionState.Mutation mutation) throws SQLException {
        try (var statement = connection.prepareStatement(APPEND)) {
            statement.setObject(1, selection.sessionId());
            statement.setLong(2, selection.revision());
            statement.setString(3, CanonicalJsonMapper.writeValueAsStringUnchecked(properties));
            statement.setString(4, mutation == null ? null : mutation.operationId());
            statement.setString(5, mutation == null ? null : mutation.property());
            statement.setString(6, mutation == null ? null : mutation.value());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("SQL session revision append did not affect exactly one row");
            }
        }
    }

    private static void scope(PreparedStatement statement, int start, UUID id, SqlSessionState.Owner owner)
            throws SQLException {
        statement.setObject(start, id);
        statement.setString(start + 1, owner.tenantId());
        statement.setString(start + 2, owner.principal());
    }

    private static Map<String, String> properties(ResultSet rows) throws SQLException {
        return CanonicalJsonMapper.readObjectTextFields(rows.getString("properties"))
                .map(SqlSessionProperties::copy)
                .orElseThrow(() -> new IllegalStateException("Invalid stored SQL session properties"));
    }

    private static Instant instant(ResultSet rows) throws SQLException {
        return rows.getObject("expires_at", OffsetDateTime.class).toInstant();
    }

    private <T> T transaction(Transaction<T> transaction) {
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                T result = transaction.execute(connection);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw failed(failure);
        }
    }

    private static SqlSessionException unavailable() {
        return new SqlSessionException(SqlSessionException.Reason.UNAVAILABLE);
    }

    private static SqlSessionException revisionConflict() {
        return new SqlSessionException(SqlSessionException.Reason.REVISION_CONFLICT);
    }

    private static IllegalStateException failed(SQLException failure) {
        return new IllegalStateException("Durable SQL session operation failed", failure);
    }

    private record Head(long revision, Instant expiresAt, boolean closed, boolean active) {}

    @FunctionalInterface
    private interface Transaction<T> {
        T execute(Connection connection) throws SQLException;
    }
}
