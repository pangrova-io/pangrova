package org.pangrova.persistence.query.postgresql.audit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.Objects;
import java.util.Optional;

import javax.sql.DataSource;

import org.pangrova.query.api.audit.QueryAuditStore;
import org.pangrova.query.api.audit.QueryAuditRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Durable query-audit store over {@code query_audit_records}
 * (schema owned by {@code V7__query_audit_records.sql}).
 *
 * <p>The in-memory store is a bounded Caffeine cache: it drops entries at its
 * maximum size and loses everything on restart, so audit history could vanish
 * silently. This store keeps one row per query for the retention window.</p>
 *
 * <p>Persistence failures are logged at ERROR with an {@code audit_record_lost}
 * marker so loss is alertable, then swallowed — an audit write must never fail
 * the query it describes.</p>
 */
public final class JdbcQueryAuditStore implements QueryAuditStore {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcQueryAuditStore.class);

    // Query ids are stable per execution, so a retried save must overwrite rather
    // than fail on the primary key.
    private static final String SQL_SAVE_COLUMNS =
            "INSERT INTO query_audit_records "
                    + "(query_id, user_id, sql_text, tenant_id, stage_count, native_attempt_count, "
                    + "native_cpu_time_ms, native_spilled_bytes, commit_proven_output_rows, wall_time_ms, "
                    + "completed_at, success";
    private static final String SQL_SAVE_VALUES = "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?";
    private static final String SQL_SAVE_UPDATE =
            "ON CONFLICT (query_id) DO UPDATE SET "
                    + "user_id = EXCLUDED.user_id, "
                    // A replay still replaces all reported metrics and timestamps. Reuse an exact
                    // unchanged SQL TEXT value rather than emitting a second out-of-line copy.
                    + "sql_text = CASE WHEN query_audit_records.sql_text COLLATE \"C\" "
                    + "IS NOT DISTINCT FROM EXCLUDED.sql_text COLLATE \"C\" "
                    + "THEN query_audit_records.sql_text ELSE EXCLUDED.sql_text END, "
                    + "tenant_id = EXCLUDED.tenant_id, stage_count = EXCLUDED.stage_count, "
                    + "native_attempt_count = EXCLUDED.native_attempt_count, "
                    + "native_cpu_time_ms = EXCLUDED.native_cpu_time_ms, "
                    + "native_spilled_bytes = EXCLUDED.native_spilled_bytes, "
                    + "commit_proven_output_rows = EXCLUDED.commit_proven_output_rows, "
                    + "wall_time_ms = EXCLUDED.wall_time_ms, "
                    + "completed_at = EXCLUDED.completed_at, success = EXCLUDED.success";

    // Unknown legacy output remains the original default. An actually known value can populate
    // the legacy column only on a new INSERT; replay never rewrites any legacy metric.
    private static final String SQL_SAVE = SQL_SAVE_COLUMNS + ") " + SQL_SAVE_VALUES + ") " + SQL_SAVE_UPDATE;
    private static final String SQL_SAVE_KNOWN_OUTPUT = SQL_SAVE_COLUMNS + ", output_rows) "
            + SQL_SAVE_VALUES + ", ?) " + SQL_SAVE_UPDATE;

    private static final String SQL_FIND_BY_ID =
            "SELECT query_id, user_id, sql_text, tenant_id, stage_count, native_attempt_count, "
                    + "native_cpu_time_ms, native_spilled_bytes, commit_proven_output_rows, wall_time_ms, "
                    + "completed_at, success "
                    + "FROM query_audit_records WHERE query_id = ? AND user_id = ?";

    private static final String SQL_DELETE_OLDER_THAN =
            "DELETE FROM query_audit_records "
                    + "WHERE completed_at < CURRENT_TIMESTAMP - make_interval(days => ?)";

    private final DataSource dataSource;

    public JdbcQueryAuditStore(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    @Override
    public void save(QueryAuditRecord record) {
        Objects.requireNonNull(record, "record must not be null");
        Long outputRows = record.outputRows();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(outputRows == null ? SQL_SAVE : SQL_SAVE_KNOWN_OUTPUT)) {
            int index = 1;
            ps.setString(index++, record.queryId());
            ps.setString(index++, record.userId());
            ps.setString(index++, record.sql());
            ps.setString(index++, record.tenantId());
            ps.setInt(index++, record.stageCount());
            // An absent counter is written as SQL NULL: a defaulted 0 would claim an audited empty measurement.
            setNullableLong(ps, index++, record.nativeAttemptCount());
            setNullableLong(ps, index++, record.nativeCpuTimeMs());
            setNullableLong(ps, index++, record.nativeSpilledBytes());
            setNullableLong(ps, index++, outputRows);
            ps.setLong(index++, record.wallTimeMs());
            ps.setTimestamp(index++, record.completedAt() == null
                    ? null : Timestamp.from(record.completedAt()));
            ps.setBoolean(index++, record.success());
            if (outputRows != null) ps.setLong(index, outputRows);
            ps.executeUpdate();
        } catch (SQLException failure) {
            LOG.error("event=audit_record_lost query_id={} error={}",
                    record.queryId(), failure.getMessage(), failure);
        }
    }

    @Override
    public Optional<QueryAuditRecord> findById(String queryId, String principal) {
        Objects.requireNonNull(queryId, "queryId must not be null");
        Objects.requireNonNull(principal, "principal must not be null");
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_FIND_BY_ID)) {
            ps.setString(1, queryId);
            ps.setString(2, principal);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                Timestamp completedAt = rs.getTimestamp("completed_at");
                return Optional.of(new QueryAuditRecord(
                        rs.getString("query_id"),
                        rs.getString("user_id"),
                        rs.getString("sql_text"),
                        rs.getString("tenant_id"),
                        rs.getInt("stage_count"),
                        nullableLong(rs, "native_attempt_count"),
                        nullableLong(rs, "native_cpu_time_ms"),
                        nullableLong(rs, "native_spilled_bytes"),
                        nullableLong(rs, "commit_proven_output_rows"),
                        rs.getLong("wall_time_ms"),
                        completedAt == null ? null : completedAt.toInstant(),
                        rs.getBoolean("success")));
            }
        } catch (SQLException failure) {
            LOG.error("event=audit_read_failed query_id={} error={}",
                    queryId, failure.getMessage(), failure);
            return Optional.empty();
        }
    }

    @Override
    public long deleteOlderThan(int retentionDays) {
        if (retentionDays <= 0) {
            throw new IllegalArgumentException("retentionDays must be positive");
        }
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_DELETE_OLDER_THAN)) {
            ps.setInt(1, retentionDays);
            return ps.executeUpdate();
        } catch (SQLException failure) {
            LOG.error("event=audit_retention_failed retention_days={} error={}",
                    retentionDays, failure.getMessage(), failure);
            return 0;
        }
    }

    private static void setNullableLong(PreparedStatement ps, int index, Long value) throws SQLException {
        if (value == null) {
            ps.setNull(index, Types.BIGINT);
        } else {
            ps.setLong(index, value.longValue());
        }
    }

    private static Long nullableLong(ResultSet rs, String column) throws SQLException {
        long value = rs.getLong(column);
        return rs.wasNull() ? null : Long.valueOf(value);
    }
}
