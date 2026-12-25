package org.pangrova.persistence.query.postgresql.session;

import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.common.client.query.SqlSessionProperties;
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
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

/** One PostgreSQL head and immutable assignment receipts; no process-local session cache. */
public final class JdbcSqlSessionStore implements SqlSessionStore {
    private static final String ACTIVE_QUOTA_SQLSTATE = "P0S01";
    private static final String OPEN = """
            WITH t AS (SELECT clock_timestamp() AS now)
            INSERT INTO sql_sessions(session_id, tenant_id, principal, current_revision, opened_at, expires_at)
            SELECT ?, ?, ?, 0, t.now, t.now + (? * interval '1 millisecond') FROM t RETURNING expires_at
            """;
    private static final String OPEN_KEYED = """
            WITH t AS (SELECT clock_timestamp() AS now)
            INSERT INTO sql_sessions(session_id, tenant_id, principal, current_revision, opened_at, expires_at,
                                     open_key_sha256, open_lifetime_ms)
            SELECT ?, ?, ?, 0, t.now, t.now + (? * interval '1 millisecond'), ?, ? FROM t
            ON CONFLICT (sql_session_open_scope(tenant_id, principal, open_key_sha256))
                WHERE open_key_sha256 IS NOT NULL DO NOTHING
            RETURNING expires_at
            """;
    private static final String READ_OPEN = """
            WITH receipt AS (
                SELECT s.session_id, s.expires_at, s.open_lifetime_ms, r.properties,
                       sql_session_receipt_replay_allowed(s.receipt_replay_until, clock_timestamp()) AS replay_allowed
                FROM sql_sessions s JOIN sql_session_revisions r ON r.session_id = s.session_id AND r.revision = 0
                WHERE s.open_key_sha256 IS NOT NULL
                  AND sql_session_open_scope(s.tenant_id, s.principal, s.open_key_sha256) =
                      sql_session_open_scope(?, ?, ?)
                  AND s.tenant_id COLLATE "C" = ? AND s.principal COLLATE "C" = ?
                  AND s.open_key_sha256 COLLATE "C" = ?
            )
            SELECT session_id, expires_at, replay_allowed, open_lifetime_ms,
                   CASE WHEN replay_allowed THEN properties END AS properties
            FROM receipt
            """;
    private static final String LOCK_HEAD = """
            SELECT current_revision, expires_at, closed_at IS NOT NULL AS closed
            FROM sql_sessions WHERE session_id = ? AND tenant_id = ? AND principal = ? FOR UPDATE
            """;
    private static final String ACTIVE_UNDER_LOCK = """
            SELECT expires_at > clock_timestamp() AS active
            FROM sql_sessions WHERE session_id = ? AND tenant_id = ? AND principal = ? AND closed_at IS NULL
            """;
    private static final String CURRENT = """
            SELECT s.current_revision, s.expires_at, s.closed_at IS NULL
                   AND s.expires_at > clock_timestamp() AS active, r.properties
            FROM sql_sessions s JOIN sql_session_revisions r ON r.session_id = s.session_id
                 AND r.revision = s.current_revision
            WHERE s.session_id = ? AND s.tenant_id = ? AND s.principal = ?
            """;
    private static final String READ_RECEIPT = """
            WITH receipt AS (
                SELECT s.expires_at, r.revision, r.properties, r.property_name, r.property_value,
                       sql_session_receipt_replay_allowed(s.receipt_replay_until, clock_timestamp()) AS replay_allowed
                FROM sql_sessions s JOIN sql_session_revisions r ON r.session_id = s.session_id
                WHERE s.session_id = ? AND s.tenant_id = ? AND s.principal = ? AND r.operation_id = ?
            )
            SELECT expires_at, revision, replay_allowed,
                   CASE WHEN replay_allowed THEN properties END AS properties,
                   CASE WHEN replay_allowed THEN property_name END AS property_name,
                   CASE WHEN replay_allowed THEN property_value END AS property_value
            FROM receipt
            """;
    private static final String READ_REVISION = """
            SELECT properties FROM sql_session_revisions WHERE session_id = ? AND revision = ?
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
    public SqlSessionState openOrReplay(SqlSessionState.Owner owner, SqlSessionState.Open request) {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(request, "open request");
        UUID candidate = UUID.randomUUID();
        return transaction(connection -> {
            // Immutable exact replays need not contend for new-session capacity.
            var accepted = readOpenReceipt(connection, owner, request);
            if (accepted.isPresent()) return accepted.orElseThrow();
            var inserted = insertKeyedHead(connection, owner, request, candidate);
            if (inserted.isEmpty()) {
                return readOpenReceipt(connection, owner, request)
                        .orElseThrow(JdbcSqlSessionStore::openConflict);
            }
            var selection = new SqlSessionState.Selection(candidate, 0);
            append(connection, selection, request.properties(), null);
            return new SqlSessionState(owner, selection, request.properties(), inserted.orElseThrow());
        });
    }

    private static Optional<Instant> insertKeyedHead(Connection connection, SqlSessionState.Owner owner,
            SqlSessionState.Open request, UUID candidate) throws SQLException {
        try (var statement = connection.prepareStatement(OPEN_KEYED)) {
            scope(statement, 1, candidate, owner);
            statement.setLong(4, request.lifetimeMillis());
            statement.setString(5, request.keyDigest());
            statement.setLong(6, request.lifetimeMillis());
            try (var rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(instant(rows)) : Optional.empty();
            }
        }
    }

    private static Optional<SqlSessionState> readOpenReceipt(Connection connection, SqlSessionState.Owner owner,
            SqlSessionState.Open request) throws SQLException {
        try (var statement = connection.prepareStatement(READ_OPEN)) {
            openScope(statement, 1, owner, request.keyDigest());
            openScope(statement, 4, owner, request.keyDigest());
            try (var rows = statement.executeQuery()) {
                // The unique scope index is only a lookup accelerator. Complete owner and key
                // equality are required separately even in the event of a digest collision.
                if (!rows.next()) return Optional.empty();
                requireReplayAllowed(rows.getBoolean("replay_allowed"));
                if (rows.getLong("open_lifetime_ms") != request.lifetimeMillis()) throw openConflict();
                var properties = properties(rows);
                if (!properties.equals(request.properties())) throw openConflict();
                var selection = new SqlSessionState.Selection(rows.getObject("session_id", UUID.class), 0);
                return Optional.of(new SqlSessionState(owner, selection, properties, instant(rows)));
            }
        }
    }

    @Override
    public SqlSessionState current(SqlSessionState.Owner owner, SqlSessionState.Selection expected) {
        Objects.requireNonNull(expected, "expected revision");
        return readActiveHead(owner, expected.sessionId(), java.util.OptionalLong.of(expected.revision()));
    }

    @Override
    public SqlSessionState activeHead(SqlSessionState.Owner owner, UUID sessionId) {
        return readActiveHead(owner, sessionId, java.util.OptionalLong.empty());
    }

    private SqlSessionState readActiveHead(SqlSessionState.Owner owner, UUID sessionId,
            java.util.OptionalLong expectedRevision) {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(sessionId, "session ID");
        try (var connection = dataSource.getConnection();
             var statement = connection.prepareStatement(CURRENT)) {
            scope(statement, 1, sessionId, owner);
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || !rows.getBoolean("active")) throw unavailable();
                long revision = rows.getLong("current_revision");
                if (expectedRevision.isPresent() && revision != expectedRevision.getAsLong()) {
                    throw revisionConflict();
                }
                var selection = new SqlSessionState.Selection(sessionId, revision);
                return new SqlSessionState(owner, selection, properties(rows), instant(rows));
            }
        } catch (SQLException failure) {
            throw failed(failure);
        }
    }

    @Override
    public Optional<SqlSessionState> mutationReceipt(SqlSessionState.Owner owner, SqlSessionState.ReceiptKey key) {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(key, "receipt key");
        try (var connection = dataSource.getConnection();
             var statement = connection.prepareStatement(READ_RECEIPT)) {
            scope(statement, 1, key.sessionId(), owner);
            statement.setString(4, key.operationId());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                requireReplayAllowed(rows.getBoolean("replay_allowed"));
                var selection = new SqlSessionState.Selection(key.sessionId(), rows.getLong("revision"));
                return Optional.of(new SqlSessionState(owner, selection, properties(rows), instant(rows)));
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
            var previous = replay(connection, owner, mutation, head);
            if (previous != null) return previous;
            // Evaluate the database clock in a fresh statement after the head lock and exact receipt lookup.
            // A new mutation is admitted at this point; an accepted historical receipt never needs an active head.
            if (head.closed() || !activeUnderLock(connection, expected.sessionId(), owner)) throw unavailable();
            if (head.revision() != expected.revision()) throw revisionConflict();
            if (head.revision() == SqlSessionState.MAX_REVISION) {
                throw new SqlSessionException(SqlSessionFailureReason.REVISION_LIMIT);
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
                return new Head(rows.getLong("current_revision"), instant(rows), rows.getBoolean("closed"));
            }
        }
    }

    private static boolean activeUnderLock(Connection connection, UUID id, SqlSessionState.Owner owner)
            throws SQLException {
        try (var statement = connection.prepareStatement(ACTIVE_UNDER_LOCK)) {
            scope(statement, 1, id, owner);
            try (var rows = statement.executeQuery()) {
                return rows.next() && rows.getBoolean("active");
            }
        }
    }

    private static SqlSessionState replay(Connection connection, SqlSessionState.Owner owner,
            SqlSessionState.Mutation mutation, Head head) throws SQLException {
        try (var statement = connection.prepareStatement(READ_RECEIPT)) {
            scope(statement, 1, mutation.expected().sessionId(), owner);
            statement.setString(4, mutation.operationId());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return null;
                // This query observes the database clock after acquiring the head lock.
                requireReplayAllowed(rows.getBoolean("replay_allowed"));
                long revision = rows.getLong("revision");
                if (revision - 1 != mutation.expected().revision()
                        || !mutation.property().equals(rows.getString("property_name"))
                        || !mutation.value().equals(rows.getString("property_value"))) {
                    throw new SqlSessionException(SqlSessionFailureReason.MUTATION_CONFLICT);
                }
                return new SqlSessionState(owner,
                        new SqlSessionState.Selection(mutation.expected().sessionId(), revision),
                        properties(rows), head.expiresAt());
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

    private static void openScope(PreparedStatement statement, int start,
            SqlSessionState.Owner owner, String keyDigest) throws SQLException {
        statement.setString(start, owner.tenantId());
        statement.setString(start + 1, owner.principal());
        statement.setString(start + 2, keyDigest);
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
        return new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
    }

    private static SqlSessionException openConflict() {
        return new SqlSessionException(SqlSessionFailureReason.OPEN_CONFLICT);
    }

    private static SqlSessionException revisionConflict() {
        return new SqlSessionException(SqlSessionFailureReason.REVISION_CONFLICT);
    }

    private static void requireReplayAllowed(boolean allowed) {
        if (!allowed) throw new SqlSessionException(SqlSessionFailureReason.RECEIPT_EXPIRED);
    }

    private static RuntimeException failed(SQLException failure) {
        if (ACTIVE_QUOTA_SQLSTATE.equals(failure.getSQLState())) {
            return new SqlSessionException(SqlSessionFailureReason.ACTIVE_QUOTA);
        }
        return new IllegalStateException("Durable SQL session operation failed", failure);
    }

    private record Head(long revision, Instant expiresAt, boolean closed) {}

    @FunctionalInterface
    private interface Transaction<T> {
        T execute(Connection connection) throws SQLException;
    }
}
