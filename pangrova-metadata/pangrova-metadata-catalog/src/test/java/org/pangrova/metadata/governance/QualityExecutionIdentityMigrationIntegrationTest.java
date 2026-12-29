package org.pangrova.metadata.governance;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real upgrade from the last schema without quality execution ownership. */
class QualityExecutionIdentityMigrationIntegrationTest {
    @Test
    void unownedLegacyRuleRemainsVisibleButCannotRunUntilExplicitlyAssigned() throws Exception {
        var source = SharedPostgresContainer.isolatedDataSource("quality_identity_upgrade");
        Flyway.configure().dataSource(source).locations("classpath:db/migration")
                .target("73").load().migrate();
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("INSERT INTO quality_rules (rule_id,rule_name,catalog_name,schema_name,table_name,"
                    + "check_expression,severity,enabled,schedule,created_at,updated_at) VALUES "
                    + "(1,'legacy','catalog','schema','orders','amount > 0','ERROR',true,'0 * * * *',now(),now())");
        }
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("434").load().migrate();
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rule = statement.executeQuery("SELECT rule_id,enabled,execution_principal,execution_tenant,"
                        + "check_expression FROM quality_rules WHERE rule_id=1 OR enabled")) {
            assertThat(rule.next()).isTrue();
            assertThat(rule.getLong("rule_id")).isEqualTo(1);
            assertThat(rule.getObject("enabled")).isEqualTo(false);
            assertThat(rule.getString("execution_principal")).isNull();
            assertThat(rule.getString("execution_tenant")).isNull();
            assertThat(rule.getString("check_expression")).isEqualTo("amount > 0");
            assertThat(rule.next()).isFalse();
        }
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            assertThatThrownBy(() -> statement.execute("UPDATE quality_rules SET enabled=true WHERE rule_id=1"))
                    .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("quality_rule_execution_identity");
            assertThatThrownBy(() -> statement.execute("UPDATE quality_rules SET execution_principal='owner' WHERE rule_id=1"))
                    .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("quality_rule_execution_identity");
        }
        var identity = new QualityExecutionIdentity("quality-owner", "tenant-a");
        assign(source, identity);
        assertEnabledIdentity(source, identity);
    }

    @Test
    void definitionUpdatePersistsReplacementIdentityAcrossConnections() throws Exception {
        var source = SharedPostgresContainer.isolatedDataSource("quality_identity_store");
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("434").load().migrate();
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("INSERT INTO quality_rules (rule_id,rule_name,catalog_name,schema_name,table_name,"
                    + "check_expression,severity,enabled,schedule,created_at,updated_at,execution_principal,"
                    + "execution_tenant) VALUES (1,'rule','catalog','schema','orders','amount > 0','ERROR',"
                    + "true,'0 * * * *',now(),now(),'owner-a','tenant-a')");
        }
        assertEnabledIdentity(source, new QualityExecutionIdentity("owner-a", "tenant-a"));
        var replacement = new QualityExecutionIdentity("owner-b", "tenant-b");
        assign(source, replacement);
        assertEnabledIdentity(source, replacement);
    }

    private static void assign(DataSource source, QualityExecutionIdentity identity) throws Exception {
        try (var connection = source.getConnection(); var statement = connection.prepareStatement(
                "UPDATE quality_rules SET enabled=true,execution_principal=?,execution_tenant=? WHERE rule_id=1")) {
            statement.setString(1, identity.principal());
            statement.setString(2, identity.tenantId());
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
    }

    private static void assertEnabledIdentity(DataSource source, QualityExecutionIdentity expected) throws Exception {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var row = statement.executeQuery(
                        "SELECT rule_id,execution_principal,execution_tenant FROM quality_rules WHERE enabled")) {
            assertThat(row.next()).isTrue();
            assertThat(row.getLong("rule_id")).isEqualTo(1);
            assertThat(row.getString("execution_principal")).isEqualTo(expected.principal());
            assertThat(row.getString("execution_tenant")).isEqualTo(expected.tenantId());
            assertThat(row.next()).isFalse();
        }
    }
}
