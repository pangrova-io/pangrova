package org.pangrova.persistence.governance.postgresql;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import javax.sql.DataSource;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityRuleStore;
import org.pangrova.governance.api.exception.QualityRuleStoreException;
import org.pangrova.governance.api.quality.IdentityQualityRuleStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * JDBC-backed implementation of {@link QualityRuleStore}.
 *
 * <p>Persists data quality rules and check results to the
 * {@code quality_rules} and {@code quality_check_results} tables.
 * Rule definitions use PostgreSQL upsert; execution results are append-only.
 * A zero result identity requests a new database-issued identity. An existing
 * explicit identity is rejected rather than replacing historical evidence.</p>
 *
 * <p>Concurrency strategy: relies on database-level row locking.
 * No in-process mutable state.</p>
 */
@ThreadSafe
public final class JdbcQualityRuleStore implements IdentityQualityRuleStore {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcQualityRuleStore.class);

    // ── SQL Constants ────────────────────────────────────────────────

    private static final String SQL_CREATE_RULE =
            "INSERT INTO quality_rules (rule_id, rule_name, catalog_name, schema_name, "
                    + "table_name, check_expression, severity, message, enabled, schedule, "
                    + "created_at, updated_at, execution_principal, execution_tenant, table_id) "
                    + "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";

    private static final String SQL_MERGE_RULE =
            "INSERT INTO quality_rules (rule_id, rule_name, catalog_name, schema_name, "
                    + "table_name, check_expression, severity, message, enabled, schedule, "
                    + "created_at, updated_at, execution_principal, execution_tenant, table_id) "
                    + "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                    + "ON CONFLICT (rule_id) DO UPDATE SET "
                    + "rule_name=EXCLUDED.rule_name, catalog_name=EXCLUDED.catalog_name, "
                    + "schema_name=EXCLUDED.schema_name, table_name=EXCLUDED.table_name, "
                    + "check_expression=EXCLUDED.check_expression, severity=EXCLUDED.severity, "
                    + "message=EXCLUDED.message, enabled=EXCLUDED.enabled, "
                    + "schedule=EXCLUDED.schedule, updated_at=EXCLUDED.updated_at, "
                    + "execution_principal=EXCLUDED.execution_principal, execution_tenant=EXCLUDED.execution_tenant "
                    + "WHERE quality_rules.table_id IS NOT DISTINCT FROM EXCLUDED.table_id";

    private static final String SQL_GET_RULE =
            "SELECT * FROM quality_rules WHERE rule_id = ?";

    private static final String SQL_GET_RULES_FOR_TABLE =
            "SELECT * FROM quality_rules "
                    + "WHERE catalog_name = ? AND schema_name = ? AND table_name = ?";

    private static final String SQL_GET_ALL_ENABLED =
            "SELECT * FROM quality_rules WHERE enabled = TRUE";

    private static final String SQL_DELETE_RULE =
            "DELETE FROM quality_rules WHERE rule_id=? AND table_id IS NOT DISTINCT FROM ? "
                    + "AND rule_name=? AND execution_principal=? AND execution_tenant=? AND updated_at=?";

    private static final String SQL_INSERT_RESULT =
            "INSERT INTO quality_check_results (result_id, rule_id, rule_name, table_name, "
                    + "severity, check_time, passed, total_rows, failed_rows, "
                    + "execution_time_ms, error_message, table_id, rule_definition, rule_sha256, "
                    + "source_snapshots, includes_append) "
                    + "VALUES (COALESCE(NULLIF(?,0),nextval(pg_get_serial_sequence("
                    + "'quality_check_results','result_id'))),?,?,?,?,?,?,?,?,?,?,?,?,?,?::jsonb,?)";

    // ── Fields ───────────────────────────────────────────────────────

    private final DataSource dataSource;

    public JdbcQualityRuleStore(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    // ── QualityRuleStore Implementation ──────────────────────────────

    @Override
    public void saveRule(DataQualityRule rule) {
        writeRule(rule, SQL_MERGE_RULE);
    }

    @Override
    public void createRule(DataQualityRule rule) {
        writeRule(rule, SQL_CREATE_RULE);
    }

    private void writeRule(DataQualityRule rule, String sql) {
        Objects.requireNonNull(rule, "rule must not be null");
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                requireRuleOwner(connection, rule);
                try (var statement = connection.prepareStatement(sql)) {
                    bindRule(statement, rule);
                    if (statement.executeUpdate() != 1) throw changedOwner();
                }
                connection.commit();
                LOG.info("event=quality_rule_saved ruleId={} ruleName={}", rule.ruleId(), rule.ruleName());
            } catch (SQLException | RuntimeException failure) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackFailure) {
                    failure.addSuppressed(rollbackFailure);
                }
                throw failure;
            }
        } catch (SQLException failure) {
            throw new QualityRuleStoreException("Failed to save quality rule ruleId=" + rule.ruleId(), failure);
        }
    }

    private static void requireRuleOwner(Connection connection, DataQualityRule rule) throws SQLException {
        if (rule.tableId() == null) return;
        try (var statement = connection.prepareStatement("INSERT INTO quality_rule_identity(rule_id,table_id) "
                + "VALUES (?,?) ON CONFLICT(rule_id) DO UPDATE SET table_id=quality_rule_identity.table_id "
                + "WHERE quality_rule_identity.table_id=EXCLUDED.table_id")) {
            statement.setLong(1, rule.ruleId());
            statement.setObject(2, rule.tableId());
            if (statement.executeUpdate() != 1) throw changedOwner();
        }
    }

    private static org.pangrova.security.api.exception.AccessDeniedException changedOwner() {
        return new org.pangrova.security.api.exception.AccessDeniedException(
                "Quality rule ID belongs to another stable table identity");
    }

    @Override
    public Optional<DataQualityRule> getRule(long ruleId) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_GET_RULE)) {
            ps.setLong(1, ruleId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(mapRule(rs));
                }
                return Optional.empty();
            }
        } catch (SQLException e) {
            throw new QualityRuleStoreException("Failed to get quality rule ruleId=" + ruleId, e);
        }
    }

    @Override
    public List<DataQualityRule> getRulesForTable(String catalogName, String schemaName,
                                                   String tableName) {
        Objects.requireNonNull(catalogName, "catalogName must not be null");
        Objects.requireNonNull(schemaName, "schemaName must not be null");
        Objects.requireNonNull(tableName, "tableName must not be null");
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_GET_RULES_FOR_TABLE)) {
            ps.setString(1, catalogName);
            ps.setString(2, schemaName);
            ps.setString(3, tableName);
            return collectRules(ps);
        } catch (SQLException e) {
            throw new QualityRuleStoreException(
                    "Failed to get rules for table=" + catalogName + "." + schemaName + "." + tableName, e);
        }
    }

    @Override
    public List<DataQualityRule> getRules(java.util.UUID tableId) {
        try (Connection connection = dataSource.getConnection();
                var statement = connection.prepareStatement(
                        "SELECT * FROM quality_rules WHERE table_id=? ORDER BY rule_id")) {
            statement.setObject(1, Objects.requireNonNull(tableId, "tableId"));
            return collectRules(statement);
        } catch (SQLException failure) {
            throw new QualityRuleStoreException("Failed to read stable quality rules", failure);
        }
    }

    @Override
    public List<DataQualityRule> getAllEnabledRules() {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_GET_ALL_ENABLED)) {
            return collectRules(ps);
        } catch (SQLException e) {
            throw new QualityRuleStoreException("Failed to list enabled quality rules", e);
        }
    }

    @Override
    public long schedulingHorizon() {
        try (var connection = dataSource.getConnection();
                var statement = connection.prepareStatement(
                        "SELECT rule_id FROM quality_rules ORDER BY rule_id DESC LIMIT 1");
                var rows = statement.executeQuery()) {
            return rows.next() ? rows.getLong(1) : 0L;
        } catch (SQLException failure) {
            throw new QualityRuleStoreException("Failed to read the quality scheduling horizon", failure);
        }
    }

    @Override
    public SchedulePage schedulingPage(long after, long through, int limit) {
        if (after < 0 || through <= after || limit <= 0 || limit > MAX_SCHEDULE_PAGE) {
            throw new IllegalArgumentException("Invalid quality scheduling page range");
        }
        try (var connection = dataSource.getConnection();
                var statement = connection.prepareStatement("""
                        SELECT * FROM quality_rules WHERE rule_id > ? AND rule_id <= ?
                        ORDER BY rule_id LIMIT ?
                        """)) {
            statement.setLong(1, after);
            statement.setLong(2, through);
            statement.setInt(3, limit);
            var rules = collectRules(statement);
            var ids = rules.stream().map(DataQualityRule::ruleId).toList();
            long visited = rules.size() == limit ? ids.get(ids.size() - 1) : through;
            return new SchedulePage(visited, ids, rules);
        } catch (SQLException failure) {
            throw new QualityRuleStoreException("Failed to read the bounded quality scheduling page", failure);
        }
    }

    @Override
    public void saveResult(QualityCheckResult result) {
        Objects.requireNonNull(result, "result must not be null");
        try (Connection conn = dataSource.getConnection()) {
            insertResult(conn, result);
            LOG.debug("event=quality_result_saved resultId={} ruleId={} passed={}",
                    result.resultId(), result.ruleId(), result.passed());
        } catch (SQLException e) {
            throw new QualityRuleStoreException(
                    "Failed to save quality check result resultId=" + result.resultId(), e);
        }
    }

    /** The rule identity and previously measured results outlive the active definition. */
    @Override
    public boolean deleteRule(DataQualityRule selected) {
        var owner = Objects.requireNonNull(selected.executionIdentity(), "executionIdentity");
        long ruleId = selected.ruleId();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_DELETE_RULE)) {
            ps.setLong(1, ruleId);
            ps.setObject(2, selected.tableId());
            ps.setString(3, selected.ruleName());
            ps.setString(4, owner.principal());
            ps.setString(5, owner.tenantId());
            ps.setTimestamp(6, Timestamp.from(selected.updatedAt()));
            int deleted = ps.executeUpdate();
            if (deleted > 0) {
                LOG.info("event=quality_rule_deleted ruleId={}", ruleId);
            }
            return deleted > 0;
        } catch (SQLException e) {
            throw new QualityRuleStoreException("Failed to delete quality rule ruleId=" + ruleId, e);
        }
    }

    // ── Private Helpers ──────────────────────────────────────────────

    // PreparedStatement parameter indices beyond the single-digit range.
    private static final int RULE_CREATED_AT_PARAM = 11;
    private static final int RULE_UPDATED_AT_PARAM = 12;
    private static final int RESULT_ERROR_MESSAGE_PARAM = 11;
    private static final int RULE_PRINCIPAL_PARAM = 13;
    private static final int RULE_TENANT_PARAM = 14;
    private static final int RULE_TABLE_ID_PARAM = 15;
    private static final int RESULT_TABLE_ID_PARAM = 12;
    private static final int RESULT_DEFINITION_PARAM = 13;
    private static final int RESULT_DIGEST_PARAM = 14;
    private static final int RESULT_SOURCES_PARAM = 15;
    private static final int RESULT_APPEND_PARAM = 16;

    private static List<DataQualityRule> collectRules(PreparedStatement ps) throws SQLException {
        try (ResultSet rs = ps.executeQuery()) {
            List<DataQualityRule> result = new ArrayList<>();
            while (rs.next()) {
                result.add(mapRule(rs));
            }
            return Collections.unmodifiableList(result);
        }
    }

    private static void bindRule(PreparedStatement ps, DataQualityRule rule) throws SQLException {
        ps.setLong(1, rule.ruleId());
        ps.setString(2, rule.ruleName());
        ps.setString(3, rule.catalogName());
        ps.setString(4, rule.schemaName());
        ps.setString(5, rule.tableName());
        ps.setString(6, rule.checkExpression());
        ps.setString(7, rule.severity().name());
        ps.setString(8, rule.message());
        ps.setBoolean(9, rule.enabled());
        ps.setString(10, rule.schedule());
        ps.setTimestamp(RULE_CREATED_AT_PARAM, rule.createdAt() != null
                ? Timestamp.from(rule.createdAt()) : Timestamp.from(Instant.now()));
        ps.setTimestamp(RULE_UPDATED_AT_PARAM, rule.updatedAt() != null
                ? Timestamp.from(rule.updatedAt()) : Timestamp.from(Instant.now()));
        QualityExecutionIdentity identity = rule.executionIdentity();
        ps.setString(RULE_PRINCIPAL_PARAM, identity == null ? null : identity.principal());
        ps.setString(RULE_TENANT_PARAM, identity == null ? null : identity.tenantId());
        ps.setObject(RULE_TABLE_ID_PARAM, rule.tableId());
    }

    static long insertResult(Connection connection, QualityCheckResult result) throws SQLException {
        try (var statement = connection.prepareStatement(SQL_INSERT_RESULT + " RETURNING result_id")) {
            bindResult(statement, result);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new SQLException("Quality result insertion returned no identity");
                return rows.getLong(1);
            }
        }
    }

    private static void bindResult(PreparedStatement ps, QualityCheckResult result)
            throws SQLException {
        ps.setLong(1, result.resultId());
        ps.setLong(2, result.ruleId());
        ps.setString(3, result.ruleName());
        ps.setString(4, result.tableName());
        ps.setString(5, result.severity().name());
        ps.setTimestamp(6, result.checkTime() != null
                ? Timestamp.from(result.checkTime()) : Timestamp.from(Instant.now()));
        ps.setBoolean(7, result.passed());
        ps.setLong(8, result.totalRows());
        ps.setLong(9, result.failedRows());
        ps.setLong(10, result.executionTimeMs());
        ps.setString(RESULT_ERROR_MESSAGE_PARAM, result.errorMessage());
        ps.setObject(RESULT_TABLE_ID_PARAM, result.tableId());
        var measurement = result.measurement();
        ps.setString(RESULT_DEFINITION_PARAM, measurement == null ? null : measurement.definition());
        ps.setString(RESULT_DIGEST_PARAM, measurement == null ? null : measurement.definitionSha256());
        ps.setString(RESULT_SOURCES_PARAM, measurement == null ? null
                : CanonicalJsonMapper.writeValueAsStringUnchecked(measurement.sources()));
        ps.setObject(RESULT_APPEND_PARAM, measurement == null ? null : measurement.includesAppend());
    }

    static DataQualityRule mapRule(ResultSet rs) throws SQLException {
        Timestamp createdAt = rs.getTimestamp("created_at");
        Timestamp updatedAt = rs.getTimestamp("updated_at");
        return new DataQualityRule(
                rs.getLong("rule_id"),
                rs.getString("rule_name"),
                rs.getString("catalog_name"),
                rs.getString("schema_name"),
                rs.getString("table_name"),
                rs.getString("check_expression"),
                Severity.valueOf(rs.getString("severity")),
                rs.getString("message"),
                rs.getBoolean("enabled"),
                rs.getString("schedule"),
                createdAt != null ? createdAt.toInstant() : null,
                updatedAt != null ? updatedAt.toInstant() : null,
                rs.getString("execution_principal") == null ? null : new QualityExecutionIdentity(
                        rs.getString("execution_principal"), rs.getString("execution_tenant")),
                rs.getObject("table_id", java.util.UUID.class));
    }
}
