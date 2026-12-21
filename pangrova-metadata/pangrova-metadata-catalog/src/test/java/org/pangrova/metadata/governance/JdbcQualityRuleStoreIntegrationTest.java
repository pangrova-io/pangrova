package org.pangrova.metadata.governance;

import org.pangrova.persistence.governance.postgresql.JdbcQualityRuleStore;
import org.pangrova.persistence.governance.postgresql.QualityRuleStores;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.flywaydb.core.Flyway;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.runtime.quality.RuleBasedWriteQualityGate;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;
import org.postgresql.ds.PGSimpleDataSource;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcQualityRuleStoreIntegrationTest extends ContainerTestBase {

    private PGSimpleDataSource dataSource;

    private static JdbcQualityRuleStore initializedStore(PGSimpleDataSource source) {
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        return new JdbcQualityRuleStore(source);
    }

    @BeforeEach
    void createIsolatedDatabase() throws SQLException {
        dataSource = (PGSimpleDataSource) SharedPostgresContainer.isolatedDataSource("quality");
    }

    @Test
    void delayedMeasurementRetainsTheExecutedDefinitionAfterDelete() throws SQLException {
        var store = initializedStore(dataSource);
        var table = java.util.UUID.randomUUID();
        var rule = new DataQualityRule(517, "positive", "cat", "schema", "orders", "amount > 0",
                Severity.ERROR, null, true, null, Instant.EPOCH, Instant.EPOCH,
                new QualityExecutionIdentity("owner", "tenant"), table);
        store.createRule(rule);
        var observed = new org.pangrova.governance.api.lineage.SourceSnapshot("iceberg", "81");
        var measured = new QualityCheckResult.Measurement(rule, java.util.Map.of("cat.schema.orders", observed), false);
        assertThat(store.deleteRule(rule)).isTrue();
        new JdbcQualityRuleStore(dataSource).saveResult(new QualityCheckResult(0, rule.ruleId(), rule.ruleName(),
                rule.tableName(), rule.severity(), Instant.now(), true, 3, 0, 15, null, table, measured));
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            try (var result = statement.executeQuery("""
                    SELECT rule_sha256, rule_definition::jsonb->>'checkExpression',
                           source_snapshots->'cat.schema.orders'->>'identity', includes_append
                    FROM quality_check_results WHERE rule_id=517
                    """)) {
                assertThat(result.next()).isTrue();
                assertThat(result.getString(1)).isEqualTo(measured.definitionSha256());
                assertThat(result.getString(2)).isEqualTo(rule.checkExpression());
                assertThat(result.getString(3)).isEqualTo(observed.identity());
                assertThat(result.getObject(4)).isEqualTo(false);
            }
            assertThatThrownBy(() -> statement.executeUpdate(
                    "UPDATE quality_check_results SET source_snapshots='{}' WHERE rule_id=517"))
                    .isInstanceOf(SQLException.class).hasMessageContaining("cannot be rewritten");
        }
    }

    @Test
    void persistsRulesAndResultsAcrossStoreRestart() throws SQLException {
        JdbcQualityRuleStore first = initializedStore(dataSource);
        Instant createdAt = Instant.parse("2026-01-01T00:00:00Z");
        Instant updatedAt = Instant.parse("2026-01-02T00:00:00Z");
        DataQualityRule original = rule(101, "initial", true, createdAt, updatedAt);
        first.saveRule(original);

        assertThat(first.getRule(101)).contains(original);
        assertThat(first.getRule(999)).isEmpty();
        assertThat(first.getRulesForTable("catalog", "schema", "orders")).containsExactly(original);
        assertThat(first.getAllEnabledRules()).containsExactly(original);

        DataQualityRule replacement = rule(101, "updated", false, createdAt.plusSeconds(60),
                updatedAt.plusSeconds(60));
        first.saveRule(replacement);

        JdbcQualityRuleStore restarted = initializedStore(dataSource);
        DataQualityRule persisted = restarted.getRule(101).orElseThrow();
        assertThat(persisted.ruleName()).isEqualTo("updated");
        assertThat(persisted.enabled()).isFalse();
        assertThat(persisted.createdAt()).isEqualTo(createdAt);
        assertThat(persisted.updatedAt()).isEqualTo(updatedAt.plusSeconds(60));
        assertThat(restarted.getAllEnabledRules()).isEmpty();
        assertThat(restarted.getRulesForTable("catalog", "schema", "orders")).containsExactly(persisted);

        QualityCheckResult result = result(501);
        restarted.saveResult(result);
        assertSqlFailure("23505", () -> restarted.saveResult(new QualityCheckResult(
                501, 101, "duplicate", "orders", Severity.ERROR,
                Instant.parse("2026-01-04T00:00:00Z"), true, 1, 0, 1, "must not replace", null)));
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery("SELECT * FROM quality_check_results WHERE result_id = 501")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong("rule_id")).isEqualTo(101);
            assertThat(rows.getString("rule_name")).isEqualTo("updated");
            assertThat(rows.getString("severity")).isEqualTo("ERROR");
            assertThat(rows.getBoolean("passed")).isFalse();
            assertThat(rows.getLong("failed_rows")).isEqualTo(2);
            assertThat(rows.getString("error_message")).isEqualTo("bad rows");
            assertThat(rows.next()).isFalse();
        }
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery("SELECT COUNT(*) FROM quality_rules")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(1);
        }
    }

    @Test
    void schedulingPageObservesDisabledIdsAndProvesGapsWithinTheOriginalPrimaryKeyRange() throws SQLException {
        var writer = initializedStore(dataSource);
        var reader = initializedStore(dataSource);
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        writer.saveRule(rule(11, "first", true, now, now));
        writer.saveRule(rule(22, "disabled", false, now, now));
        writer.saveRule(rule(44, "last", true, now, now));

        assertThat(reader.schedulingHorizon()).isEqualTo(44L);
        var first = reader.schedulingPage(0L, 44L, 2);
        assertThat(first.lastVisited()).isEqualTo(22L);
        assertThat(first.observedIds()).containsExactly(11L, 22L);
        assertThat(first.rules()).extracting(DataQualityRule::enabled).containsExactly(true, false);

        var original = writer.getRule(44L).orElseThrow();
        writer.saveRule(rule(44, "last", true, now, now.plusSeconds(1)));
        assertThat(writer.deleteRule(original)).isFalse();
        assertThat(writer.deleteRule(writer.getRule(44L).orElseThrow())).isTrue();
        var retired = reader.schedulingPage(first.lastVisited(), 44L, 2);
        assertThat(retired.lastVisited()).isEqualTo(44L);
        assertThat(retired.observedIds()).isEmpty();
    }

    @Test
    void initializationFailureIsStructuredAndPreservesSqlCause() throws SQLException {
        // The schema exists, but the schema owner has not initialized it.
        // Opening the production provider must leave it empty and preserve PostgreSQL's cause.
        assertSqlFailure("42P01", () -> QualityRuleStores.jdbc(dataSource));
        try (var connection = dataSource.getConnection(); var query = connection.createStatement();
                var rows = query.executeQuery("SELECT to_regclass('quality_rules') IS NULL")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getBoolean(1)).isTrue();
        }
    }

    @Test
    void readAndWriteFailuresAreNeverReportedAsEmptyOrSuccess() throws SQLException {
        JdbcQualityRuleStore store = initializedStore(dataSource);
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE quality_rules");
            statement.execute("DROP TABLE quality_check_results");
        }

        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        assertSqlFailure("42P01", () -> store.saveRule(rule(101, "initial", true, now, now)));
        assertSqlFailure("42P01", () -> store.getRule(101));
        assertSqlFailure("42P01", () -> store.getRulesForTable("catalog", "schema", "orders"));
        assertSqlFailure("42P01", store::getAllEnabledRules);
        assertSqlFailure("42P01", () -> store.saveResult(result(501)));
    }

    @Test
    void writeGateFailsClosedWhenRuleReadFails() throws SQLException {
        JdbcQualityRuleStore store = initializedStore(dataSource);
        RuleBasedWriteQualityGate gate = new RuleBasedWriteQualityGate(store, new TestQualityRuleExecutor());

        var noRules = gate.allowsWrite("quality-test-tenant", "catalog", "schema", "orders");
        assertThat(noRules).isTrue();
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery("SELECT count(*) FROM quality_check_results")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isZero();
        }

        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE quality_rules");
        }

        assertSqlFailure("42P01", () -> gate.allowsWrite("quality-test-tenant", "catalog", "schema", "orders"));
    }

    private static void assertSqlFailure(String sqlState,
                                         org.assertj.core.api.ThrowableAssert.ThrowingCallable operation) {
        assertThatThrownBy(operation)
                .isInstanceOf(PangrovaException.class)
                .satisfies(throwable -> {
                    PangrovaException failure = (PangrovaException) throwable;
                    assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.METADATA_METASTORE_ERROR);
                    assertThat(failure.getCause()).isInstanceOf(SQLException.class);
                    assertThat(((SQLException) failure.getCause()).getSQLState()).isEqualTo(sqlState);
                });
    }

    private static DataQualityRule rule(long id, String name, boolean enabled,
                                        Instant createdAt, Instant updatedAt) {
        return new DataQualityRule(id, name, "catalog", "schema", "orders", "amount > 0",
                Severity.ERROR, "bad rows", enabled, null, createdAt, updatedAt,
                new QualityExecutionIdentity("quality-test-user", "quality-test-tenant"), null);
    }

    private static QualityCheckResult result(long id) {
        return new QualityCheckResult(id, 101, "updated", "orders", Severity.ERROR,
                Instant.parse("2026-01-03T00:00:00Z"), false, 10, 2, 17, "bad rows", null);
    }

}
