package org.pangrova.governance.runtime.quality;

import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityRuleExecutor;
import org.pangrova.governance.runtime.quality.TestQualityRuleExecutor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests GovernanceStatementHandler uses QualityRuleExecutor for actual
 * quality check execution instead of hardcoded passed=true.
 */
class GovernanceStatementHandlerTest {

    private static final QualityExecutionIdentity OWNER =
            new QualityExecutionIdentity("quality-test-user", "quality-test-tenant");
    private static final GovernanceStatementHandler.RuleScope SCOPE = new GovernanceStatementHandler.RuleScope(
            "catalog", "schema", "table", java.util.UUID.randomUUID(), OWNER);

    private InMemoryQualityRuleStore ruleStore;
    private GovernanceStatementHandler handler;

    @BeforeEach
    void setUp() {
        ruleStore = new InMemoryQualityRuleStore();
        AlertChannelRegistry channelRegistry = new AlertChannelRegistry();
        DataQualityAlerter alerter = new DataQualityAlerter(channelRegistry);
        handler = new GovernanceStatementHandler(
                ruleStore, new TestQualityRuleExecutor(), alerter);
    }

    @Test
    void handleRunCheckCannotPassWithoutADataPlaneRunner() {
        DataQualityRule rule = rule(1, "null_check", "col IS NOT NULL");
        ruleStore.saveRule(rule);

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> handler.handleRunCheck(
                () -> SCOPE, new TestQualityRuleExecutor()))
                .isInstanceOf(org.pangrova.governance.api.exception.GovernanceQueryException.class)
                .hasMessageContaining("was not evaluated");
        assertTrue(ruleStore.getRecentResults().isEmpty());
    }

    @Test
    void handleRunCheckReportsMeasuredFailure() {
        FailingRuleExecutor failingExecutor = new FailingRuleExecutor();
        GovernanceStatementHandler failHandler = new GovernanceStatementHandler(
                ruleStore, failingExecutor,
                new DataQualityAlerter(new AlertChannelRegistry()));

        DataQualityRule rule = rule(2, "bad_rule", "col > 0");
        ruleStore.saveRule(rule);

        List<QualityCheckResult> results = failHandler.handleRunCheck(() -> SCOPE, failingExecutor);

        assertEquals(1, results.size());
        assertFalse(results.get(0).passed());
        assertEquals("simulated failure", results.get(0).errorMessage());
    }

    @Test
    void handleRunCheckSkipsDisabledRules() {
        DataQualityRule enabled = rule(1, "enabled_rule", "col > 0");
        DataQualityRule disabled = new DataQualityRule(
                2, "disabled_rule", "catalog", "schema", "table",
                "col > 0", Severity.WARNING, "msg", false, null,
                Instant.now(), Instant.now(),
                OWNER, SCOPE.tableId());
        ruleStore.saveRule(enabled);
        ruleStore.saveRule(disabled);
        handler = new GovernanceStatementHandler(ruleStore, new FailingRuleExecutor(),
                new DataQualityAlerter(new AlertChannelRegistry()));

        List<QualityCheckResult> results = handler.handleRunCheck(() -> SCOPE, new FailingRuleExecutor());

        assertEquals(1, results.size());
        assertEquals("enabled_rule", results.get(0).ruleName());
    }

    @Test
    void handleRunCheckHandlesExecutorException() {
        QualityRuleExecutor crashing = rule -> { throw new RuntimeException("executor crash"); };
        GovernanceStatementHandler exHandler = new GovernanceStatementHandler(
                ruleStore, crashing,
                new DataQualityAlerter(new AlertChannelRegistry()));

        ruleStore.saveRule(rule(1, "crash_rule", "col > 0"));

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> exHandler.handleRunCheck(() -> SCOPE, crashing))
                .isInstanceOf(RuntimeException.class).hasMessage("executor crash");
        assertTrue(ruleStore.getRecentResults().isEmpty());
    }

    @Test
    void handleCreateRulePersistsToStore() {
        DataQualityRule rule = rule(10, "new_rule", "col IS NOT NULL");
        handler.handleCreateRule(rule);

        assertTrue(ruleStore.getRule(10).isPresent());
        assertEquals("new_rule", ruleStore.getRule(10).get().ruleName());
    }

    @Test
    void handleShowRulesReturnsMatchingRules() {
        ruleStore.saveRule(rule(1, "rule_a", "col > 0"));
        ruleStore.saveRule(rule(2, "rule_b", "col IS NOT NULL"));

        List<DataQualityRule> rules = handler.handleShowRules(SCOPE);

        assertEquals(2, rules.size());
    }

    @Test
    void showAndRunRejectARecreatedTableAtTheAuthorizedName() {
        ruleStore.saveRule(rule(1, "stale", "col > 0"));
        var replacement = new GovernanceStatementHandler.RuleScope(
                "catalog", "schema", "table", java.util.UUID.randomUUID(), OWNER);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> handler.handleShowRules(replacement))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> handler.handleRunCheck(
                () -> replacement, new TestQualityRuleExecutor()))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        assertTrue(ruleStore.getRecentResults().isEmpty());
    }

    @Test
    void runReauthorizesBeforeEveryRuleAndStopsWhenTheTableChanges() {
        ruleStore.saveRule(rule(1, "first", "col > 0"));
        ruleStore.saveRule(rule(2, "second", "col < 100"));
        var replacement = new GovernanceStatementHandler.RuleScope(
                "catalog", "schema", "table", java.util.UUID.randomUUID(), OWNER);
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        var service = new GovernanceStatementHandler(ruleStore, new FailingRuleExecutor(),
                new DataQualityAlerter(new AlertChannelRegistry()));

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> service.handleRunCheck(
                () -> checks.incrementAndGet() <= 2 ? SCOPE : replacement, new FailingRuleExecutor()))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        assertEquals(3, checks.get());
        assertEquals(1, ruleStore.getRecentResults().size());
    }

    @Test
    void runRejectsDefinitionChangesBetweenListingAndDispatch() {
        ruleStore.saveRule(rule(1, "positive", "col > 0"));
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> handler.handleRunCheck(() -> {
            if (checks.incrementAndGet() == 2) {
                ruleStore.saveRule(rule(1, "positive", "col > 100"));
            }
            return SCOPE;
        }, new TestQualityRuleExecutor())).isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        assertTrue(ruleStore.getRecentResults().isEmpty());
    }

    @Test
    void showAndRunRequireBothPrincipalAndTenant() {
        ruleStore.saveRule(rule(1, "private_rule", "col > 0"));
        for (var identity : List.of(new QualityExecutionIdentity("someone", OWNER.tenantId()),
                new QualityExecutionIdentity(OWNER.principal(), "another-tenant"))) {
            var other = new GovernanceStatementHandler.RuleScope(
                    "catalog", "schema", "table", SCOPE.tableId(), identity);
            assertTrue(handler.handleShowRules(other).isEmpty());
            assertTrue(handler.handleRunCheck(() -> other, new TestQualityRuleExecutor()).isEmpty());
        }
        assertTrue(ruleStore.getRecentResults().isEmpty());
    }

    private static DataQualityRule rule(long id, String name, String expression) {
        return new DataQualityRule(id, name, "catalog", "schema", "table",
                expression, Severity.WARNING, "msg", true, null,
                Instant.now(), Instant.now(),
                OWNER, SCOPE.tableId());
    }

    /** Executor that always returns a failed result. */
    static class FailingRuleExecutor implements QualityRuleExecutor {
        @Override
        public QualityCheckResult execute(DataQualityRule rule) {
            return new QualityCheckResult(
                    0, rule.ruleId(), rule.ruleName(), rule.tableName(),
                    rule.severity(), Instant.now(), false, 100, 50, 10,
                    "simulated failure", rule.tableId());
        }
    }
}
