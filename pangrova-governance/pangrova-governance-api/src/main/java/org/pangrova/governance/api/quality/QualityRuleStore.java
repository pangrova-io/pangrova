package org.pangrova.governance.api.quality;

import org.pangrova.common.api.annotation.Experimental;

import java.util.List;
import java.util.Optional;

/**
 * SPI for persisting data quality rules and results.
 */
@Experimental
public interface QualityRuleStore {
    void saveRule(DataQualityRule rule);
    void createRule(DataQualityRule rule);
    /** Remove only the selected rule under its captured table, name, execution owner and revision. */
    boolean deleteRule(DataQualityRule selected);
    Optional<DataQualityRule> getRule(long ruleId);
    List<DataQualityRule> getRulesForTable(String catalogName, String schemaName, String tableName);
    List<DataQualityRule> getAllEnabledRules();
    /** A finite scheduling scan is separate from the legacy bootstrap lookup. */
    int MAX_SCHEDULE_PAGE = 128;

    record SchedulePage(long lastVisited, List<Long> observedIds, List<DataQualityRule> rules) {
        public SchedulePage {
            observedIds = List.copyOf(observedIds);
            rules = List.copyOf(rules);
        }
    }

    default long schedulingHorizon() {
        throw new UnsupportedOperationException("No durable quality scheduling scan");
    }

    default SchedulePage schedulingPage(long after, long through, int limit) {
        throw new UnsupportedOperationException("No durable quality scheduling scan");
    }

    void saveResult(QualityCheckResult result);
}
