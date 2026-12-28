package org.pangrova.governance.runtime.quality;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.GovernanceQueryRunner;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityMeasurementPayload;
import org.pangrova.governance.quality.executor.sql.SqlQualityRuleExecutor;

/** One previously authorized manual RUN. The parent-bound runner owns data access and split evidence. */
@Internal
public final class ManualQualityMeasurement {
    private ManualQualityMeasurement() {}

    /** Evaluate one exact rule through the admitted query runner and require evidence before returning. */
    public static QualityMeasurementPayload execute(String executionId, QualityExecutionIdentity subject,
            DataQualityRule selected, GovernanceQueryRunner runner) {
        QualityMeasurementPayload.requireSelection(executionId, subject, selected);
        var result = QualityRuleEvaluation.execute(new SqlQualityRuleExecutor(runner), selected);
        return QualityMeasurementPayload.capture(executionId, subject, selected, result);
    }
}
