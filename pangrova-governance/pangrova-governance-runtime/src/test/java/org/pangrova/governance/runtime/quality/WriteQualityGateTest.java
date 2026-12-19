package org.pangrova.governance.runtime.quality;

import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityRuleExecutor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that the pre-commit write quality gate blocks writes when
 * ERROR-severity rules fail, and allows writes when all rules pass
 * or only WARNING/INFO rules fail.
 */
class WriteQualityGateTest {

    private InMemoryQualityRuleStore ruleStore;

    @BeforeEach
    void setUp() {
        ruleStore = new InMemoryQualityRuleStore();
    }

    @Test
    void unconfiguredEvaluationRejectsWithoutFabricatingMeasuredResults() {
        var tableId = java.util.UUID.randomUUID();
        ruleStore.saveRule(new DataQualityRule(1, "required_positive", "catalog", "schema", "test_table",
                "amount > 0", Severity.ERROR, "msg", true, null, Instant.now(), Instant.now(),
                new QualityExecutionIdentity("quality-test-user", "quality-test-tenant"), tableId));
        var gate = new RuleBasedWriteQualityGate(ruleStore,
                new org.pangrova.governance.runtime.quality.TestQualityRuleExecutor());

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> gate.allowsWrite("quality-test-tenant", "catalog", "schema", "test_table"))
                .isInstanceOf(org.pangrova.governance.api.exception.GovernanceQueryException.class)
                .hasMessageContaining("was not evaluated");
        assertThat(ruleStore.getRecentResults()).isEmpty();
    }

    @Test
    void violatingErrorRule_blocksWrite() {
        DataQualityRule errorRule = rule(1, "not_null_check", "col IS NOT NULL", Severity.ERROR);
        ruleStore.saveRule(errorRule);

        QualityRuleExecutor failingExecutor = rule -> new QualityCheckResult(
                0, rule.ruleId(), rule.ruleName(), rule.tableName(),
                rule.severity(), Instant.now(), false, 100, 5, 10,
                "5 rows have NULL values in col", null);

        RuleBasedWriteQualityGate gate = new RuleBasedWriteQualityGate(ruleStore, failingExecutor);

        boolean result = gate.allowsWrite("quality-test-tenant", "catalog", "schema", "test_table");

        assertThat(result).isFalse();
        assertThat(ruleStore.getRecentResults()).extracting(QualityCheckResult::ruleName)
                .containsExactly("not_null_check");
        assertThat(ruleStore.getRecentResults()).hasSize(1);
        assertThat(ruleStore.getRecentResults().get(0).passed()).isFalse();
    }

    @Test
    void allRulesPassing_allowsWrite() {
        DataQualityRule rule = rule(1, "positive_check", "amount > 0", Severity.ERROR);
        ruleStore.saveRule(rule);

        QualityRuleExecutor passingExecutor = r -> new QualityCheckResult(
                0, r.ruleId(), r.ruleName(), r.tableName(),
                r.severity(), Instant.now(), true, 100, 0, 5, null, null);

        RuleBasedWriteQualityGate gate = new RuleBasedWriteQualityGate(ruleStore, passingExecutor);

        boolean result = gate.allowsWrite("quality-test-tenant", "catalog", "schema", "test_table");

        assertThat(result).isTrue();
        assertThat(ruleStore.getRecentResults()).noneMatch(r -> !r.passed() && r.severity() == Severity.ERROR);
        assertThat(ruleStore.getRecentResults()).hasSize(1);
        assertThat(ruleStore.getRecentResults().get(0).passed()).isTrue();
    }

    @Test
    void warningRuleFailing_doesNotBlockWrite() {
        DataQualityRule warningRule = rule(1, "format_check", "email LIKE '%@%'", Severity.WARNING);
        ruleStore.saveRule(warningRule);

        QualityRuleExecutor failingExecutor = r -> new QualityCheckResult(
                0, r.ruleId(), r.ruleName(), r.tableName(),
                r.severity(), Instant.now(), false, 50, 3, 8,
                "3 rows have invalid email format", null);

        RuleBasedWriteQualityGate gate = new RuleBasedWriteQualityGate(ruleStore, failingExecutor);

        boolean result = gate.allowsWrite("quality-test-tenant", "catalog", "schema", "test_table");

        assertThat(result).isTrue();
        assertThat(ruleStore.getRecentResults()).noneMatch(r -> !r.passed() && r.severity() == Severity.ERROR);
        assertThat(ruleStore.getRecentResults()).hasSize(1);
        assertThat(ruleStore.getRecentResults().get(0).passed()).isFalse();
    }

    @Test
    void sharedTableOnlyExecutesAndPersistsRulesOfTheWritingTenant() {
        ruleStore.saveRule(rule(1, "local", "amount > 0", Severity.ERROR));
        ruleStore.saveRule(new DataQualityRule(2, "foreign", "catalog", "schema", "test_table",
                "amount > 100", Severity.ERROR, "private", true, null, Instant.now(), Instant.now(),
                new QualityExecutionIdentity("quality-test-user", "other-tenant"), null));
        var gate = new RuleBasedWriteQualityGate(ruleStore, rule -> {
            assertThat(rule.ruleId()).isEqualTo(1);
            return new QualityCheckResult(0, rule.ruleId(), rule.ruleName(), rule.tableName(),
                    rule.severity(), Instant.now(), false, 1, 1, 5, "violation", rule.tableId());
        });

        var result = gate.allowsWrite("quality-test-tenant", "catalog", "schema", "test_table");

        assertThat(result).isFalse();
        assertThat(ruleStore.getRecentResults()).extracting(QualityCheckResult::ruleName).containsExactly("local");
        assertThat(ruleStore.getRecentResults()).extracting(QualityCheckResult::ruleId).containsExactly(1L);
        assertThat(gate.allowsWrite("third-tenant", "catalog", "schema", "test_table")).isTrue();
    }

    @Test
    void missingWriteTenantFailsEvenOnATableWithoutRules() {
        var gate = new RuleBasedWriteQualityGate(ruleStore, new UnconfiguredQualityRuleExecutor());
        for (String invalid : new String[]{null, "", " "}) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    gate.allowsWrite(invalid, "catalog", "schema", "test_table"))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("tenant");
        }
    }

    @Test
    void noRulesForTable_allowsWrite() {
        RuleBasedWriteQualityGate gate = new RuleBasedWriteQualityGate(
                ruleStore, r -> { throw new AssertionError("should not be called"); });

        boolean result = gate.allowsWrite("quality-test-tenant", "catalog", "schema", "no_rules_table");

        assertThat(result).isTrue();
        assertThat(ruleStore.getRecentResults()).isEmpty();
    }

    @Test
    void disabledRules_areSkipped() {
        DataQualityRule disabled = new DataQualityRule(
                1, "disabled_rule", "catalog", "schema", "test_table",
                "col > 0", Severity.ERROR, "msg", false, null,
                Instant.now(), Instant.now(),
                new QualityExecutionIdentity("quality-test-user", "quality-test-tenant"), null);
        ruleStore.saveRule(disabled);

        RuleBasedWriteQualityGate gate = new RuleBasedWriteQualityGate(
                ruleStore, r -> { throw new AssertionError("should not be called"); });

        boolean result = gate.allowsWrite("quality-test-tenant", "catalog", "schema", "test_table");

        assertThat(result).isTrue();
        assertThat(ruleStore.getRecentResults()).isEmpty();
    }

    @Test
    void multipleRules_oneErrorFails_blocksWrite() {
        ruleStore.saveRule(rule(1, "null_check", "col IS NOT NULL", Severity.ERROR));
        ruleStore.saveRule(rule(2, "range_check", "val BETWEEN 0 AND 100", Severity.WARNING));

        QualityRuleExecutor executor = r -> {
            boolean passed = r.ruleId() != 1;
            return new QualityCheckResult(
                    0, r.ruleId(), r.ruleName(), r.tableName(),
                    r.severity(), Instant.now(), passed, 100,
                    passed ? 0 : 10, 5,
                    passed ? null : "10 violations found", null);
        };

        RuleBasedWriteQualityGate gate = new RuleBasedWriteQualityGate(ruleStore, executor);

        boolean result = gate.allowsWrite("quality-test-tenant", "catalog", "schema", "test_table");

        assertThat(result).isFalse();
        assertThat(ruleStore.getRecentResults()).filteredOn(r -> !r.passed() && r.severity() == Severity.ERROR)
                .extracting(QualityCheckResult::ruleName).containsExactly("null_check");
        assertThat(ruleStore.getRecentResults()).hasSize(2);
    }

    @Test
    void resultsArePersistedToStore() {
        ruleStore.saveRule(rule(1, "persist_check", "col > 0", Severity.ERROR));

        QualityRuleExecutor executor = r -> new QualityCheckResult(
                0, r.ruleId(), r.ruleName(), r.tableName(),
                r.severity(), Instant.now(), true, 50, 0, 3, null, null);

        RuleBasedWriteQualityGate gate = new RuleBasedWriteQualityGate(ruleStore, executor);
        gate.allowsWrite("quality-test-tenant", "catalog", "schema", "test_table");

        List<QualityCheckResult> stored = ruleStore.getRecentResults();
        assertThat(stored).hasSize(1);
        assertThat(stored.get(0).ruleName()).isEqualTo("persist_check");
    }

    @Test
    void executorException_treatedAsFailure() {
        ruleStore.saveRule(rule(1, "crash_rule", "col > 0", Severity.ERROR));

        QualityRuleExecutor crashingExecutor = r -> {
            throw new RuntimeException("executor crashed");
        };

        RuleBasedWriteQualityGate gate = new RuleBasedWriteQualityGate(ruleStore, crashingExecutor);

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> gate.allowsWrite("quality-test-tenant", "catalog", "schema", "test_table"))
                .isInstanceOf(RuntimeException.class).hasMessage("executor crashed");
        assertThat(ruleStore.getRecentResults()).isEmpty();
    }

    @Test
    void executorCannotDowngradeAnErrorOrSubstituteAnotherRulesSuccess() {
        var rule = rule(17, "mandatory", "col > 0", Severity.ERROR);
        ruleStore.saveRule(rule);
        for (QualityRuleExecutor invalid : List.<QualityRuleExecutor>of(
                r -> new QualityCheckResult(0, r.ruleId(), r.ruleName(), r.tableName(), Severity.WARNING,
                        Instant.now(), false, 5, 1, 1, "violation", r.tableId()),
                r -> new QualityCheckResult(0, r.ruleId() + 1, r.ruleName(), r.tableName(), r.severity(),
                        Instant.now(), true, 5, 0, 1, null, r.tableId()),
                r -> new QualityCheckResult(0, r.ruleId(), r.ruleName(), r.tableName(), r.severity(),
                        Instant.now(), true, 5, 1, 1, null, r.tableId()))) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    new RuleBasedWriteQualityGate(ruleStore, invalid).allowsWrite("quality-test-tenant", "catalog", "schema", "test_table"))
                    .isInstanceOf(IllegalStateException.class);
        }
        assertThat(ruleStore.getRecentResults()).isEmpty();
    }

    @Test
    void executionFailureCannotBeDowngradedByWarningOrInfoSeverity() {
        for (Severity severity : Severity.values()) {
            var unmeasured = new InMemoryQualityRuleStore();
            unmeasured.saveRule(rule(1, "unmeasured", "col > 0", severity));
            var gate = new RuleBasedWriteQualityGate(unmeasured, r -> {
                throw new org.pangrova.governance.api.exception.GovernanceQueryException("", "runner unavailable");
            });
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> gate.allowsWrite("quality-test-tenant", "catalog", "schema", "test_table"))
                    .isInstanceOf(org.pangrova.governance.api.exception.GovernanceQueryException.class)
                    .hasMessage("runner unavailable");
            assertThat(unmeasured.getRecentResults()).isEmpty();
        }
    }

    private static DataQualityRule rule(long id, String name, String expression, Severity severity) {
        return new DataQualityRule(id, name, "catalog", "schema", "test_table",
                expression, severity, "msg", true, null,
                Instant.now(), Instant.now(),
                new QualityExecutionIdentity("quality-test-user", "quality-test-tenant"), null);
    }
}
