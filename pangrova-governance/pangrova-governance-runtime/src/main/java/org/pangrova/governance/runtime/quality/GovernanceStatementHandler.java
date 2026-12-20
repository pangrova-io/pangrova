package org.pangrova.governance.runtime.quality;

import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityRuleExecutor;
import org.pangrova.governance.api.quality.QualityRuleStore;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

/**
 * Runs quality rule administration and checks for the scheduler and embedded callers.
 */
public class GovernanceStatementHandler {

    private static final Logger LOG = LoggerFactory.getLogger(GovernanceStatementHandler.class);

    private final QualityRuleStore ruleStore;
    private final QualityRuleExecutor ruleExecutor;
    private final DataQualityAlerter alerter;

    public GovernanceStatementHandler(QualityRuleStore ruleStore,
                                      QualityRuleExecutor ruleExecutor,
                                      DataQualityAlerter alerter) {
        this.ruleStore = checkNotNull(ruleStore, "ruleStore must not be null");
        this.ruleExecutor = checkNotNull(ruleExecutor, "ruleExecutor must not be null");
        this.alerter = checkNotNull(alerter, "alerter must not be null");
    }

    /** Bootstrap from the same authority that handles rule changes. Discovery owns its own finite scan. */
    public int scheduleEnabledRules(CronScheduler scheduler) {
        if (scheduler.usesDiscovery()) return 0;
        var enabled = ruleStore.getAllEnabledRules();
        enabled.forEach(scheduler::scheduleRule);
        return enabled.size();
    }

    public void handleCreateRule(DataQualityRule rule) {
        ruleStore.createRule(rule);
        LOG.info("event=quality_rule_created ruleName={} tableName={}",
                rule.ruleName(), rule.tableName());
    }

    /** The caller and stable table resolved by authorization of a quality statement. */
    public record RuleScope(String catalog, String schema, String table, UUID tableId,
                            QualityExecutionIdentity owner) {
        public RuleScope {
            Objects.requireNonNull(catalog, "catalog");
            Objects.requireNonNull(schema, "schema");
            Objects.requireNonNull(table, "table");
            Objects.requireNonNull(tableId, "tableId");
            Objects.requireNonNull(owner, "owner");
        }

        private void requireTarget(DataQualityRule rule) {
            if (!tableId.equals(rule.tableId()) || !catalog.equals(rule.catalogName())
                    || !schema.equals(rule.schemaName()) || !table.equals(rule.tableName())) {
                throw new AccessDeniedException("Quality target changed after authorization");
            }
        }
    }

    /** Returns the caller's definitions only while the authorized table binding still matches. */
    public List<DataQualityRule> handleShowRules(RuleScope scope) {
        var owned = ruleStore.getRulesForTable(scope.catalog(), scope.schema(), scope.table()).stream()
                .filter(rule -> scope.owner().equals(rule.executionIdentity())).toList();
        owned.forEach(scope::requireTarget);
        return owned;
    }

    /** A missing rule and a rule owned by another principal have the same outcome. */
    public DataQualityRule handleDropRule(Supplier<RuleScope> authorize, String name) {
        RuleScope scope = authorize.get();
        var selected = handleShowRules(scope).stream().filter(rule -> rule.ruleName().equals(name))
                .findFirst().orElseThrow(() -> new IllegalArgumentException("No matching quality rule"));
        if (!scope.equals(authorize.get()) || !ruleStore.deleteRule(selected)) {
            throw new AccessDeniedException("Quality rule changed before deletion");
        }
        return selected;
    }

    /** Reauthorize each read and reload the exact definition selected for this RUN. */
    public List<QualityCheckResult> handleRunCheck(Supplier<RuleScope> authorize, QualityRuleExecutor executor) {
        Objects.requireNonNull(executor, "executor");
        var scope = authorize.get();
        return handleShowRules(scope).stream().filter(DataQualityRule::enabled).map(rule -> {
            if (!scope.equals(authorize.get())) {
                throw new AccessDeniedException("Quality execution scope changed before the requested check");
            }
            return handleRunRule(rule, executor).orElseThrow(() ->
                    new IllegalStateException("Quality rule changed before the requested check"));
        }).toList();
    }

    Optional<QualityCheckResult> handleRunRule(DataQualityRule selected, QualityRuleExecutor executor) {
        return ruleStore.getRule(selected.ruleId()).filter(DataQualityRule::enabled).map(current -> {
            if (!selected.equals(current)) {
                throw new AccessDeniedException("Quality rule changed before the requested check");
            }
            return executeAndAlert(current, executor);
        });
    }

    /** Reloads the original timer binding before executing the latest eligible rule. */
    Optional<QualityCheckResult> handleScheduledRule(DataQualityRule scheduled) {
        return handleScheduledRule(scheduled, ruleExecutor);
    }

    /** Executes a reloaded rule under the caller's originally admitted scheduled SQL context. */
    @org.pangrova.common.api.annotation.Internal
    public Optional<QualityCheckResult> handleScheduledRule(DataQualityRule scheduled,
            QualityRuleExecutor scheduledExecutor) {
        Objects.requireNonNull(scheduledExecutor, "scheduledExecutor");
        return ruleStore.getRule(scheduled.ruleId()).filter(DataQualityRule::enabled)
                .filter(current -> sameScheduledBinding(scheduled, current))
                .map(rule -> executeAndAlert(rule, scheduledExecutor));
    }

    static boolean sameScheduledBinding(DataQualityRule first, DataQualityRule second) {
        return first.ruleId() == second.ruleId()
                && Objects.equals(first.schedule(), second.schedule())
                && Objects.equals(first.tableId(), second.tableId())
                && Objects.equals(first.executionIdentity(), second.executionIdentity());
    }

    private QualityCheckResult executeAndAlert(DataQualityRule rule, QualityRuleExecutor executor) {
        QualityCheckResult result = QualityRuleEvaluation.execute(executor, rule);
        ruleStore.saveResult(result);
        alerter.alert(result);
        return result;
    }
}
