package org.pangrova.testing.testkit.postgres;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GovernanceRetirementIntegrationTest extends ContainerTestBase {
    @Test
    void onlyAnEmptyAuthorityCanBeRetired() throws Exception {
        var source = SharedPostgres.productionTopologyDataSource("governance_retirement");
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("434").load().migrate();
        var retirement = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("435").load();
        var fixed = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("435")
                .initSql("SET default_transaction_isolation = 'repeatable read'").load();
        assertThatThrownBy(fixed::migrate).isInstanceOf(FlywayException.class)
                .hasStackTraceContaining("Governance retirement requires READ COMMITTED isolation");

        try (var connection = source.getConnection(); var sql = connection.createStatement()) {
            for (var row : List.of(
                    "INSERT INTO quality_rule_identity VALUES (3, '00000000-0000-0000-0000-000000000001')",
                    "INSERT INTO governance_audit_trail (actor,operation_type,resource_path) VALUES ('a','edit','t')",
                    """
                    INSERT INTO quality_rules (rule_id,rule_name,catalog_name,schema_name,table_name,
                        check_expression,severity,enabled,created_at,updated_at)
                    VALUES (1,'r','c','s','t','id>0','ERROR',false,now(),now())
                    """,
                    """
                    INSERT INTO quality_check_results (rule_id,rule_name,table_name,severity,check_time,passed)
                    VALUES (2,'r','t','ERROR',now(),false)
                    """)) {
                assertThat(sql.executeUpdate(row)).isOne();
                assertThatThrownBy(retirement::migrate).isInstanceOf(FlywayException.class)
                        .hasStackTraceContaining("Cannot retire nonempty PostgreSQL Governance tables");
                try (var rows = sql.executeQuery("""
                        SELECT (SELECT count(*) FROM quality_rules) + (SELECT count(*) FROM quality_rule_identity)
                             + (SELECT count(*) FROM quality_check_results) + (SELECT count(*) FROM governance_audit_trail)
                        """)) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isOne();
                }
                sql.execute("TRUNCATE quality_check_results, quality_rules, quality_rule_identity, governance_audit_trail");
            }
            assertThat(retirement.migrate().migrationsExecuted).isOne();
            retirement.validate();
            assertThat(retirement.migrate().migrationsExecuted).isZero();
            try (var rows = sql.executeQuery("""
                    SELECT to_regclass('quality_rules'), to_regclass('quality_rule_identity'),
                           to_regclass('quality_check_results'), to_regclass('governance_audit_trail'),
                           to_regprocedure('guard_quality_result_version()'), to_regclass('evaluation_runs')
                    """)) {
                assertThat(rows.next()).isTrue();
                for (int i = 1; i <= 5; i++) assertThat(rows.getString(i)).isNull();
                assertThat(rows.getString(6)).isEqualTo("evaluation_runs");
            }
        }
    }
}
