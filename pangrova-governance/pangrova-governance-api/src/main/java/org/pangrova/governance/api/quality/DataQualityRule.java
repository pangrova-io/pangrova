package org.pangrova.governance.api.quality;

import org.pangrova.governance.api.enums.Severity;

import java.time.Instant;

/**
 * Data quality rule definition.
 */
public record DataQualityRule(
    long ruleId,
    String ruleName,
    String catalogName,
    String schemaName,
    String tableName,
    String checkExpression,
    Severity severity,
    String message,
    boolean enabled,
    String schedule,
    Instant createdAt,
    Instant updatedAt,
    QualityExecutionIdentity executionIdentity,
    java.util.UUID tableId
) {
    public DataQualityRule {
        if (ruleId <= 0) {
            throw new IllegalArgumentException("Quality rule requires a positive ruleId");
        }
        requireText(ruleName, "ruleName");
        requireText(catalogName, "catalogName");
        requireText(schemaName, "schemaName");
        requireText(tableName, "tableName");
        requireText(checkExpression, "checkExpression");
        if (severity == null) {
            throw new IllegalArgumentException("Quality rule requires a severity");
        }
        if (enabled && executionIdentity == null) {
            throw new IllegalArgumentException("Enabled quality rules require an execution identity");
        }
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Quality rule " + name + " must not be blank");
        }
    }
}
