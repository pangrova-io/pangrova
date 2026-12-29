package org.pangrova.server.coordinator.governance;

import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.exception.GovernanceQueryException;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityQueryResult;
import org.pangrova.governance.quality.executor.sql.SqlQualityRuleExecutor;

import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.parser.api.ast.statement.DataQualityStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Executes generated quality SQL against PostgreSQL; not Native or public SQL E2E. */
class QualityPredicateSqlIntegrationTest extends ContainerTestBase {
    private static final java.util.UUID TABLE_ID = java.util.UUID.fromString("00000000-0000-0000-0000-000000000001");


    @Test
    void falseAndUnknownPredicatesBothViolateTheRuleInActualSql() throws Exception {
        var postgres = QualityPostgres.POSTGRES;
        String schema = "quality_predicate_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             var statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute("CREATE TABLE " + schema + ".rows (id BIGINT, amount BIGINT)");
            statement.execute("INSERT INTO " + schema + ".rows VALUES (1, 1), (2, -1), (3, 0), (4, NULL)");
            var samples = new ArrayList<List<String>>();
            var executor = new SqlQualityRuleExecutor((request, identity) ->
                    executeSql(connection, QualityReadSql.render(request), samples));
            var now = Instant.now();
            var rule = new DataQualityRule(1, "positive_amount", connection.getCatalog(), schema,
                    "rows", "amount > 0", Severity.WARNING, "must be positive", true, null, now, now,
                new QualityExecutionIdentity("quality-test-user", "quality-test-tenant"), TABLE_ID);

            var result = executor.execute(rule);

            assertThat(result.passed()).isFalse();
            assertThat(result.totalRows()).isEqualTo(4);
            assertThat(result.failedRows()).isEqualTo(3);
            assertThat(samples).containsExactlyInAnyOrder(
                    List.of("2", "-1"), List.of("3", "0"), List.of("4", "null"));
            assertThat(result.errorMessage()).contains("3 of 4");
        }
    }

    @Test
    void storedRuleNegatesTheEntireDisjunctionForNullableRows() throws Exception {
        var postgres = QualityPostgres.POSTGRES;
        String schema = "quality_grouped_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
                var statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute("CREATE TABLE " + schema + ".rows (id BIGINT, amount BIGINT)");
            statement.execute("INSERT INTO " + schema + ".rows VALUES (1,1), (2,2), (3,3), (4,-1), (5,NULL)");
            var target = connection.getCatalog() + "." + schema + ".rows";
            var predicate = "NOT (amount <= 0 OR amount = 3) AND (amount IS NULL OR amount > 0)";
            String ddl = "CREATE DATA QUALITY RULE grouped ON " + target
                    + " CHECK (" + predicate + ") SEVERITY WARNING";
            var create = (DataQualityStatement.Create) new AntlrSqlParser().parse(ddl);
            var expression = QualityRuleStatements.expression(create, connection.getCatalog(), schema, "rows", TABLE_ID);
            assertThat(QualityReadSql.expression(expression)).isEqualTo(QualityReadSql.expression(predicate));
            var now = Instant.now();
            var rule = new DataQualityRule(1, "grouped", connection.getCatalog(), schema, "rows",
                    expression, Severity.WARNING, "nullable group", true, null, now, now,
                    new QualityExecutionIdentity("alice", "tenant"), TABLE_ID);
            var samples = new ArrayList<List<String>>();
            var executor = new SqlQualityRuleExecutor((request, identity) ->
                    executeSql(connection, QualityReadSql.render(request), samples));
            var result = QualityRuleStatements.runResult(List.of(executor.execute(rule)));
            assertThat(result.rows()).singleElement().satisfies(row -> {
                assertThat(row.getLong("rule_id")).isEqualTo(rule.ruleId());
                assertThat(row.getLong("total_rows")).isEqualTo(5);
                assertThat(row.getLong("failed_rows")).as("3, -1 and SQL NULL").isEqualTo(3);
                assertThat(row.getBoolean("passed")).isFalse();
            });
            assertThat(samples).containsExactlyInAnyOrder(List.of("3", "3"), List.of("4", "-1"), List.of("5", "null"));
            statement.execute("DROP TABLE " + schema + ".rows");
            assertThatThrownBy(() -> executor.execute(rule)).isInstanceOf(GovernanceQueryException.class)
                    .hasRootCauseInstanceOf(SQLException.class);
        }
    }

    @Test
    void invalidPredicatesAreRejectedBeforePersistentAdmission() {
        for (var invalid : List.of("amount > ?", "COUNT(*) > 0")) {
            String ddl = "CREATE DATA QUALITY RULE bad ON warehouse.raw.orders CHECK (" + invalid + ") SEVERITY ERROR";
            var create = (DataQualityStatement.Create) new AntlrSqlParser().parse(ddl);
            assertThatThrownBy(() -> QualityRuleStatements.expression(create, "warehouse", "raw", "orders", TABLE_ID))
                    .isInstanceOf(RuntimeException.class);
        }
    }

    private static QualityQueryResult executeSql(Connection connection, String sql,
                                                List<List<String>> samples) {
        try (var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
            if (sql.startsWith("SELECT COUNT(*)")) {
                assertThat(result.next()).isTrue();
                long total = result.getLong("total_rows");
                long failed = result.getLong("failed_rows");
                assertThat(result.next()).isFalse();
                return new QualityQueryResult(total, failed, List.of(), java.util.Map.of());
            }
            while (result.next()) {
                samples.add(List.of(String.valueOf(result.getObject(1)), String.valueOf(result.getObject(2))));
            }
            return new QualityQueryResult(samples.size(), samples.size(), samples, java.util.Map.of());
        } catch (SQLException failure) {
            throw new GovernanceQueryException(sql, "Actual PostgreSQL quality query failed", failure);
        }
    }
}
