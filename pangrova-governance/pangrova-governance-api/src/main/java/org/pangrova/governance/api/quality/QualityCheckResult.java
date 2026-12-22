package org.pangrova.governance.api.quality;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.lineage.SourceSnapshot;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Result of a data quality check execution. */
public record QualityCheckResult(
    long resultId,
    long ruleId,
    String ruleName,
    String tableName,
    Severity severity,
    Instant checkTime,
    boolean passed,
    long totalRows,
    long failedRows,
    long executionTimeMs,
    String errorMessage,
    UUID tableId,
    Measurement measurement
) {
    /** An executor with no observed SQL inputs cannot assert versioned SQL evidence. */
    public QualityCheckResult(long resultId, long ruleId, String ruleName, String tableName, Severity severity,
            Instant checkTime, boolean passed, long totalRows, long failedRows, long executionTimeMs,
            String errorMessage, UUID tableId) {
        this(resultId, ruleId, ruleName, tableName, severity, checkTime, passed, totalRows, failedRows,
                executionTimeMs, errorMessage, tableId, null);
    }

    public QualityCheckResult {
        if (measurement != null) {
            var rule = measurement.rule();
            if (ruleId != rule.ruleId() || !rule.ruleName().equals(ruleName) || !rule.tableName().equals(tableName)
                    || rule.severity() != severity || !rule.tableId().equals(tableId)) {
                throw new IllegalArgumentException("Measured rule does not match the result");
            }
        }
    }

    /** Immutable definition actually executed, completed read revisions and any additional literal append. */
    public record Measurement(DataQualityRule rule, Map<String, SourceSnapshot> sources, boolean includesAppend) {
        public Measurement {
            Objects.requireNonNull(rule.tableId(), "Measured rule must have a stable table");
            Objects.requireNonNull(rule.executionIdentity(), "Measured rule must have an owner");
            sources = Map.copyOf(sources);
        }

        /** Exact UTF-8 JSON persisted with the result, including the original owner and definition timestamps. */
        public String definition() {
            return CanonicalJsonMapper.writeValueAsStringUnchecked(rule);
        }

        /** Identifies the definition even after a rule of the same name has replaced it. */
        public String definitionSha256() {
            return Sha256Digests.sha256Hex(definition());
        }

        /** A write may count extra rows without changing the committed source vector. */
        public Measurement withAppend() {
            return new Measurement(rule, sources, true);
        }
    }
}
