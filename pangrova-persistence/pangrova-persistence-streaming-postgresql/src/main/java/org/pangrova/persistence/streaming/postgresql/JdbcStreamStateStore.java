package org.pangrova.persistence.streaming.postgresql;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.StaleEpochException;
import org.pangrova.common.exception.StreamQuotaExceededException;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.StreamStateStore;
import org.pangrova.streaming.api.exception.StreamingStoreException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * JDBC-backed implementation of {@link StreamStateStore}.
 *
 * <p>Persists CDC ingestion stream state to the {@code ingestion_stream_state}
 * table created by migration V1. Uses insert-only creation and compares
 * checkpoint identity, tenant and epoch
 * on updates/deletion so a stale instance cannot mutate a replacement stream.</p>
 *
 * <p>Concurrency strategy: database transactions serialize capacity-increasing
 * lifecycle changes for each tenant and fence exact stream revisions. No in-process
 * mutable state. Map fields (sourceProperties,
 * streamProperties) are serialized as simple {@code key=value} lines.</p>
 */
@ThreadSafe
public final class JdbcStreamStateStore implements StreamStateStore {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcStreamStateStore.class);

    private static final int DEFAULT_MAX_ACTIVE_STREAMS_PER_TENANT = 10;
    private static final String ACTIVE_CAPACITY_LOCK = """
            SELECT pg_advisory_xact_lock(hashtextextended(jsonb_build_array(
                'pangrova.stream.active-capacity', 'ingestion_stream_state'::regclass::oid,
                CAST(? AS text))::text, 0))
            """;
    private static final String ACTIVE_COUNT = """
            SELECT count(*) FROM ingestion_stream_state
            WHERE tenant_id = ? AND lifecycle_state IN ('RUNNING', 'CREATING')
            """;

    private final DataSource dataSource;
    private final int maxActiveStreamsPerTenant;

    public JdbcStreamStateStore(DataSource dataSource) {
        this(dataSource, DEFAULT_MAX_ACTIVE_STREAMS_PER_TENANT);
    }

    /**
     * Creates a store with the same active-capacity limit as its peer Coordinators.
     */
    public JdbcStreamStateStore(DataSource dataSource, int maxActiveStreamsPerTenant) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        if (maxActiveStreamsPerTenant <= 0) {
            throw new IllegalArgumentException("maxActiveStreamsPerTenant must be positive");
        }
        this.maxActiveStreamsPerTenant = maxActiveStreamsPerTenant;
    }

    @Override
    public boolean createState(StreamState state) {
        String sql = "INSERT INTO ingestion_stream_state ("
                + "stream_name, tenant_id, checkpoint_id, lifecycle_state, target_table, "
                + "source_provider, source_properties, source_format, stream_properties, "
                + "creator_identity, coordinator_id, epoch, schema_version, "
                + "error_message, records_consumed, records_written, "
                + "records_dead_lettered, last_offset_commit_time, created_at, updated_at) "
                + "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                + "ON CONFLICT (stream_name) DO NOTHING";
        return inCapacityTransaction(state.tenantId(), connection -> {
            boolean created = executeUpdateReturning(connection, sql, ps -> bindState(ps, state)) == 1;
            if (created && occupiesCapacity(state.lifecycleState())) {
                requireWithinCapacity(connection, state.tenantId());
            }
            return created;
        });
    }

    @Override
    public void saveState(StreamState state) {
        saveStateIfEpoch(state, state.epoch());
    }

    @Override
    public Optional<StreamState> loadState(String streamName) {
        String sql = "SELECT * FROM ingestion_stream_state WHERE stream_name = ?";
        return executeQuery(sql, ps -> ps.setString(1, streamName), rs -> {
            if (rs.next()) {
                return Optional.of(mapRow(rs));
            }
            return Optional.empty();
        });
    }

    @Override
    public List<StreamState> listByTenant(String tenantId) {
        String sql = "SELECT * FROM ingestion_stream_state WHERE tenant_id = ?";
        return executeQuery(sql, ps -> ps.setString(1, tenantId), JdbcStreamStateStore::mapRows);
    }

    @Override
    public boolean delete(StreamState state) {
        String sql = "DELETE FROM ingestion_stream_state WHERE stream_name = ? "
                + "AND tenant_id = ? AND checkpoint_id = ? AND epoch = ?";
        return executeUpdateReturning(sql, ps -> {
            ps.setString(1, state.streamName());
            ps.setString(2, state.tenantId());
            ps.setString(3, state.checkpointId());
            ps.setLong(4, state.epoch());
        }) == 1;
    }

    @Override
    public void saveStateIfEpoch(StreamState state, long expectedEpoch) {
        String sql = "UPDATE ingestion_stream_state SET "
                + "tenant_id = ?, lifecycle_state = ?, target_table = ?, "
                + "source_provider = ?, source_properties = ?, source_format = ?, stream_properties = ?, "
                + "creator_identity = ?, coordinator_id = ?, epoch = ?, "
                + "schema_version = ?, error_message = ?, "
                + "records_consumed = ?, records_written = ?, "
                + "records_dead_lettered = ?, last_offset_commit_time = ?, "
                + "updated_at = ? "
                + "WHERE stream_name = ? AND epoch = ? AND tenant_id = ? AND checkpoint_id = ?";
        if (occupiesCapacity(state.lifecycleState())) {
            inCapacityTransaction(state.tenantId(), connection -> {
                StreamLifecycleState previous = lockedLifecycle(connection, state, expectedEpoch);
                requireUpdated(executeUpdateReturning(connection, sql,
                        ps -> bindStreamCasUpdate(ps, state, expectedEpoch)), state, expectedEpoch);
                if (!occupiesCapacity(previous)) {
                    requireWithinCapacity(connection, state.tenantId());
                }
                return null;
            });
        } else {
            requireUpdated(executeUpdateReturning(sql, ps -> bindStreamCasUpdate(ps, state, expectedEpoch)),
                    state, expectedEpoch);
        }
        LOG.info("action=stream_state_cas_save streamName={} state={} expectedEpoch={} newEpoch={}",
                state.streamName(), state.lifecycleState(), expectedEpoch, state.epoch());
    }

    private static boolean occupiesCapacity(StreamLifecycleState state) {
        return state == StreamLifecycleState.RUNNING || state == StreamLifecycleState.CREATING;
    }

    private static void requireUpdated(int affected, StreamState state, long expectedEpoch) {
        if (affected != 1) {
            throw new StaleEpochException(state.streamName(), expectedEpoch);
        }
    }

    private static StreamLifecycleState lockedLifecycle(Connection connection, StreamState state, long expectedEpoch)
            throws SQLException {
        String sql = """
                SELECT lifecycle_state FROM ingestion_stream_state
                WHERE stream_name=? AND epoch=? AND tenant_id=? AND checkpoint_id=?
                FOR UPDATE
                """;
        try (var statement = connection.prepareStatement(sql)) {
            statement.setString(1, state.streamName());
            statement.setLong(2, expectedEpoch);
            statement.setString(3, state.tenantId());
            statement.setString(4, state.checkpointId());
            try (var row = statement.executeQuery()) {
                if (!row.next()) {
                    throw new StaleEpochException(state.streamName(), expectedEpoch);
                }
                return StreamLifecycleState.valueOf(row.getString(1));
            }
        }
    }

    private void requireWithinCapacity(Connection connection, String tenantId) throws SQLException {
        try (var count = connection.prepareStatement(ACTIVE_COUNT)) {
            count.setString(1, tenantId);
            try (var row = count.executeQuery()) {
                if (!row.next()) {
                    throw new SQLException("Missing stream capacity count");
                }
                if (row.getLong(1) > maxActiveStreamsPerTenant) {
                    throw new StreamQuotaExceededException(PangrovaErrorCode.STREAM_QUOTA_EXCEEDED,
                            "Tenant " + tenantId + " exceeds max streams limit: " + maxActiveStreamsPerTenant);
                }
            }
        }
    }

    private <T> T inCapacityTransaction(String tenantId, JdbcOperations.SqlFunction<Connection, T> operation) {
        try (var connection = dataSource.getConnection()) {
            // A waiter must observe the preceding holder's commit, not a pre-lock transaction snapshot.
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            try {
                try (var lock = connection.prepareStatement(ACTIVE_CAPACITY_LOCK)) {
                    lock.setString(1, tenantId);
                    lock.execute();
                }
                T result = operation.apply(connection);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                JdbcOperations.rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new StreamingStoreException("Failed to update stream active capacity", failure);
        }
    }

    private static void bindStreamCasUpdate(PreparedStatement ps, StreamState state,
                                            long expectedEpoch) throws SQLException {
        int i = 1;
        ps.setString(i++, state.tenantId());
        ps.setString(i++, state.lifecycleState().name());
        ps.setString(i++, state.targetTable());
        ps.setString(i++, state.sourceProvider());
        ps.setString(i++, serializeMap(state.sourceProperties()));
        ps.setString(i++, state.sourceFormat());
        setNullableString(ps, i++, serializeMap(state.streamProperties()));
        setNullableString(ps, i++, state.creatorIdentity());
        setNullableString(ps, i++, state.coordinatorId());
        ps.setLong(i++, state.epoch());
        ps.setInt(i++, state.schemaVersion());
        setNullableString(ps, i++, state.errorMessage());
        ps.setLong(i++, state.recordsConsumed());
        ps.setLong(i++, state.recordsWritten());
        ps.setLong(i++, state.recordsDeadLettered());
        setNullableTimestamp(ps, i++, state.lastOffsetCommitTime());
        ps.setTimestamp(i++, Timestamp.from(state.updatedAt()));
        ps.setString(i++, state.streamName());
        ps.setLong(i++, expectedEpoch);
        ps.setString(i++, state.tenantId());
        ps.setString(i, state.checkpointId());
    }

    // ── Row mapping ─────────────────────────────────────────────────

    private static StreamState mapRow(ResultSet rs) throws SQLException {
        Timestamp lastCommit = rs.getTimestamp("last_offset_commit_time");
        return new StreamState(
                rs.getString("stream_name"),
                rs.getString("tenant_id"),
                rs.getString("checkpoint_id"),
                StreamLifecycleState.valueOf(rs.getString("lifecycle_state")),
                rs.getString("target_table"),
                rs.getString("source_provider"),
                deserializeMap(rs.getString("source_properties")),
                rs.getString("source_format"),
                deserializeMap(rs.getString("stream_properties")),
                rs.getString("creator_identity"),
                rs.getString("coordinator_id"),
                rs.getLong("epoch"),
                rs.getInt("schema_version"),
                rs.getString("error_message"),
                rs.getLong("records_consumed"),
                rs.getLong("records_written"),
                rs.getLong("records_dead_lettered"),
                lastCommit != null ? lastCommit.toInstant() : null,
                rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("updated_at").toInstant());
    }

    static List<StreamState> mapRows(ResultSet rs) throws SQLException {
        List<StreamState> result = new ArrayList<>();
        while (rs.next()) {
            result.add(mapRow(rs));
        }
        return List.copyOf(result);
    }

    private static void bindState(PreparedStatement ps, StreamState s) throws SQLException {
        int i = 1;
        ps.setString(i++, s.streamName());
        ps.setString(i++, s.tenantId());
        ps.setString(i++, s.checkpointId());
        ps.setString(i++, s.lifecycleState().name());
        ps.setString(i++, s.targetTable());
        ps.setString(i++, s.sourceProvider());
        ps.setString(i++, serializeMap(s.sourceProperties()));
        ps.setString(i++, s.sourceFormat());
        setNullableString(ps, i++, serializeMap(s.streamProperties()));
        setNullableString(ps, i++, s.creatorIdentity());
        setNullableString(ps, i++, s.coordinatorId());
        ps.setLong(i++, s.epoch());
        ps.setInt(i++, s.schemaVersion());
        setNullableString(ps, i++, s.errorMessage());
        ps.setLong(i++, s.recordsConsumed());
        ps.setLong(i++, s.recordsWritten());
        ps.setLong(i++, s.recordsDeadLettered());
        setNullableTimestamp(ps, i++, s.lastOffsetCommitTime());
        ps.setTimestamp(i++, Timestamp.from(s.createdAt()));
        ps.setTimestamp(i, Timestamp.from(s.updatedAt()));
    }

    // ── Map serialization ───────────────────────────────────────────
    // Simple key=value\n format. No external JSON library needed.
    // Keys and values are escaped: \n → \\n, = → \\=, \\ → \\\\

    static String serializeMap(Map<String, String> map) {
        if (map == null || map.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> entry : map.entrySet()) {
            if (!sb.isEmpty()) {
                sb.append('\n');
            }
            sb.append(escape(entry.getKey()))
                    .append('=')
                    .append(escape(entry.getValue()));
        }
        return sb.toString();
    }

    static Map<String, String> deserializeMap(String text) {
        if (text == null || text.isEmpty()) {
            return Map.of();
        }
        Map<String, String> map = new LinkedHashMap<>();
        for (String line : text.split("\n")) {
            int sep = findUnescapedEquals(line);
            if (sep < 0) {
                continue;
            }
            String key = unescape(line.substring(0, sep));
            String value = unescape(line.substring(sep + 1));
            map.put(key, value);
        }
        return Collections.unmodifiableMap(map);
    }

    private static String escape(String s) {
        return s.replace("\\", "\\\\")
                .replace("=", "\\=")
                .replace("\n", "\\n");
    }

    private static String unescape(String s) {
        StringBuilder sb = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\\' && i + 1 < s.length()) {
                sb.append(unescapeChar(s.charAt(i + 1)));
                i++;
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    private static char unescapeChar(char next) {
        return switch (next) {
            case '\\' -> '\\';
            case '=' -> '=';
            case 'n' -> '\n';
            default -> next;
        };
    }

    private static int findUnescapedEquals(String line) {
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '\\') {
                i++; // skip escaped char
            } else if (c == '=') {
                return i;
            }
        }
        return -1;
    }

    // ── Nullable helpers ────────────────────────────────────────────

    private static void setNullableString(PreparedStatement ps, int idx, String val)
            throws SQLException {
        if (val != null) {
            ps.setString(idx, val);
        } else {
            ps.setNull(idx, Types.VARCHAR);
        }
    }

    private static void setNullableTimestamp(PreparedStatement ps, int idx, Instant val)
            throws SQLException {
        if (val != null) {
            ps.setTimestamp(idx, Timestamp.from(val));
        } else {
            ps.setNull(idx, Types.TIMESTAMP);
        }
    }

    // ── JDBC helpers ────────────────────────────────────────────────

    private <T> T executeQuery(String sql,
                               JdbcOperations.SqlConsumer binder,
                               JdbcOperations.SqlFunction<ResultSet, T> extractor) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            binder.accept(ps);
            try (ResultSet rs = ps.executeQuery()) {
                return extractor.apply(rs);
            }
        } catch (SQLException e) {
            throw new StreamingStoreException("Query failed: " + sql, e);
        }
    }

    private int executeUpdateReturning(String sql, JdbcOperations.SqlConsumer binder) {
        try (Connection conn = dataSource.getConnection()) {
            return executeUpdateReturning(conn, sql, binder);
        } catch (SQLException e) {
            throw new StreamingStoreException("Update failed: " + sql, e);
        }
    }

    private static int executeUpdateReturning(Connection connection, String sql, JdbcOperations.SqlConsumer binder)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.accept(statement);
            return statement.executeUpdate();
        }
    }
}
