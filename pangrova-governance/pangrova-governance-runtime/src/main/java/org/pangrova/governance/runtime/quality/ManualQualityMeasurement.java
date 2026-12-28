package org.pangrova.governance.runtime.quality;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.GovernanceQueryRunner;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityMeasurementPayload;
import org.pangrova.governance.quality.executor.sql.SqlQualityRuleExecutor;

import java.util.List;
import java.util.function.Function;

/** One previously authorized manual RUN. The parent-bound runner owns data access and split evidence. */
@Internal
public final class ManualQualityMeasurement {
    private ManualQualityMeasurement() {}

    /** Every rule belongs to one authorized selection. No intermediate object can be published. */
    public static QualityMeasurementPayload execute(String executionId, QualityExecutionIdentity subject,
            long ruleRevision, List<DataQualityRule> selected,
            Function<DataQualityRule, GovernanceQueryRunner> runner) {
        var rules = List.copyOf(selected);
        QualityMeasurementPayload.requireSelection(executionId, subject, ruleRevision, rules);
        var results = rules.stream().map(rule -> QualityRuleEvaluation.execute(
                new SqlQualityRuleExecutor(runner.apply(rule)), rule)).toList();
        return QualityMeasurementPayload.capture(executionId, subject, ruleRevision, rules, results);
    }
}
