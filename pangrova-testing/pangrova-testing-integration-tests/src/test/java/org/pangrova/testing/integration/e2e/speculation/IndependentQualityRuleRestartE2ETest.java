package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.client.jdbc.PangrovaStatement;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;

import java.sql.SQLException;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Two active rules keep one original execution readable across drop, recreate, revocation and restart. */
@E2ETest
class IndependentQualityRuleRestartE2ETest extends ContainerTestBase {
    @Test
    void twoActiveRulesKeepOriginalExecutionAcrossDeleteRecreateRevocationAndRestart() throws Exception {
        try (var processes = new IndependentLocalProcesses()) {
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                processes.startSecondWorker();
                String name = "quality_two_" + UUID.randomUUID().toString().replace("-", "");
                String table = "spec_catalog.default." + name;
                processes.command("CREATE TABLE " + table + " (id BIGINT)", ResultProtocol.GRPC_TLS);
                UUID tableId;
                long firstRule;
                long secondRule;
                String firstExecution;
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    try (var rule = sql.executeQuery("CREATE DATA QUALITY RULE positive ON " + table
                            + " CHECK (id > 0) SEVERITY ERROR")) {
                        assertThat(rule.next()).isTrue();
                        firstRule = rule.getLong("rule_id");
                        tableId = UUID.fromString(rule.getString("table_id"));
                    }
                    try (var rule = sql.executeQuery("CREATE DATA QUALITY RULE above_three ON " + table
                            + " CHECK (id > 3) SEVERITY WARNING")) {
                        assertThat(rule.next()).isTrue();
                        secondRule = rule.getLong("rule_id");
                        assertThat(secondRule).isGreaterThan(firstRule);
                        assertThat(rule.getString("table_id")).isEqualTo(tableId.toString());
                    }
                    sql.execute("INSERT INTO " + table + " VALUES (3)");
                    firstExecution = sql.unwrap(PangrovaStatement.class)
                            .lastAcceptedSubmission().orElseThrow().queryId();
                }
                var first = ProcessQualityMeasurements.read(processes, firstExecution, table, tableId, firstRule);
                var second = ProcessQualityMeasurements.read(processes, firstExecution, table, tableId, secondRule);
                assertThat(second.committedRevision()).isEqualTo(first.committedRevision());
                assertThat(first.totalRows()).isEqualTo(1);
                assertThat(first.failedRows()).isZero();
                assertThat(second.totalRows()).isEqualTo(1);
                assertThat(second.failedRows()).isEqualTo(1);

                long replacement;
                String secondExecution;
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    try (var dropped = sql.executeQuery("DROP DATA QUALITY RULE above_three ON " + table)) {
                        assertThat(dropped.next()).isTrue();
                        assertThat(dropped.getLong("rule_id")).isEqualTo(secondRule);
                    }
                    ProcessQualityMeasurements.assertHidden(processes, firstExecution, table, tableId, firstRule);
                    ProcessQualityMeasurements.assertHidden(processes, firstExecution, table, tableId, secondRule);
                    try (var rule = sql.executeQuery("CREATE DATA QUALITY RULE above_three ON " + table
                            + " CHECK (id > 3) SEVERITY WARNING")) {
                        assertThat(rule.next()).isTrue();
                        replacement = rule.getLong("rule_id");
                        assertThat(replacement).isGreaterThan(secondRule);
                        assertThat(rule.getString("table_id")).isEqualTo(tableId.toString());
                    }
                    ProcessQualityMeasurements.assertHidden(processes, firstExecution, table, tableId, secondRule);
                    sql.execute("INSERT INTO " + table + " VALUES (4)");
                    secondExecution = sql.unwrap(PangrovaStatement.class)
                            .lastAcceptedSubmission().orElseThrow().queryId();
                }
                var recreated = ProcessQualityMeasurements.read(processes, secondExecution, table, tableId,
                        firstRule);
                var replacementResult = ProcessQualityMeasurements.read(processes, secondExecution, table,
                        tableId, replacement);
                assertThat(replacementResult.committedRevision()).isEqualTo(recreated.committedRevision());
                assertThat(recreated.totalRows()).isEqualTo(2);
                assertThat(recreated.failedRows()).isZero();
                assertThat(replacementResult.totalRows()).isEqualTo(2);
                assertThat(replacementResult.failedRows()).isEqualTo(1);

                processes.restartQueryCoordinator();
                var restarted = ProcessQualityMeasurements.read(processes, secondExecution, table, tableId,
                        firstRule);
                var restartedReplacement = ProcessQualityMeasurements.read(processes, secondExecution, table,
                        tableId, replacement);
                assertThat(restarted).isEqualTo(recreated);
                assertThat(restartedReplacement).isEqualTo(replacementResult);
                ProcessQualityMeasurements.assertHidden(processes, firstExecution, table, tableId, firstRule);
                ProcessQualityMeasurements.assertHidden(processes, firstExecution, table, tableId, replacement);
                try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                        var rules = sql.executeQuery("SHOW DATA QUALITY RULES ON " + table)) {
                    assertThat(rules.next()).isTrue();
                    assertThat(rules.getLong("rule_id")).isEqualTo(firstRule);
                    assertThat(rules.next()).isTrue();
                    assertThat(rules.getLong("rule_id")).isEqualTo(replacement);
                    assertThat(rules.next()).isFalse();
                }

                processes.revokeTenantMembership();
                try {
                    assertThatThrownBy(() -> {
                        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                            sql.executeQuery("SHOW DATA QUALITY RULES ON " + table);
                        }
                    }).isInstanceOf(SQLException.class);
                } finally {
                    processes.stagePrivilege("GRANT TENANT \"" + ProcessSecurityAuthority.TENANT + "\" TO \""
                            + ProcessSecurityAuthority.USER + "\"");
                }
                assertThat(ProcessQualityMeasurements.read(processes, secondExecution, table, tableId,
                        firstRule)).isEqualTo(recreated);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Quality restart diagnostics: "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }
}
