package org.pangrova.governance.quality.executor.sql;

import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;

import static org.pangrova.common.validation.Preconditions.checkNotNull;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.exception.GovernanceQueryException;
import org.pangrova.governance.api.quality.GovernanceQueryRunner;
import org.pangrova.governance.api.quality.QualityQueryResult;
import org.pangrova.governance.api.quality.QualityReadRequest;
import org.pangrova.governance.api.quality.QualityRuleExecutor;

/**
 * Executes data quality rules by running SQL against actual table data
 * through an explicitly supplied authorized read runner.
 *
 * <p>For each rule, constructs a SQL query that counts total rows and
 * violating rows, then collects a bounded sample of failing rows for
 * diagnostic purposes. Results are reported to the governance audit log.</p>
 *
 * <p>The runner parses the rule's {@code checkExpression} as one expression
 * before constructing the count or sample query. A row passes if the expression evaluates to true; it fails
 * otherwise, including SQL UNKNOWN (NULL). The executor runs two queries:</p>
 * <ol>
 *   <li>Count query: total rows and failing rows</li>
 *   <li>Sample query: up to {@link QualityQueryResult#MAX_SAMPLES} failing rows</li>
 * </ol>
 */
public final class SqlQualityRuleExecutor implements QualityRuleExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(SqlQualityRuleExecutor.class);

    /** Nanoseconds per millisecond, for elapsed-time conversion. */
    private static final long NANOS_PER_MILLI = 1_000_000;

    private final GovernanceQueryRunner queryRunner;

    /**
     * Creates an executor that delegates SQL execution to the provided runner.
     *
     * @param queryRunner executes SQL against the query engine
     */
    public SqlQualityRuleExecutor(GovernanceQueryRunner queryRunner) {
        this.queryRunner = checkNotNull(queryRunner, "queryRunner must not be null");
    }

    @Override
    public QualityCheckResult execute(DataQualityRule rule) {
        checkNotNull(rule, "rule must not be null");
        if (!rule.enabled() || rule.executionIdentity() == null) {
            throw new IllegalArgumentException("Quality rule is disabled or has no execution identity");
        }
        validateExpression(rule);

        long startNanos = System.nanoTime();
        try {
            QualityQueryResult queryResult = runCountQuery(rule);
            List<List<String>> samples = queryResult.failedRows() > 0
                    ? runSampleQuery(rule, queryResult)
                    : List.of();

            long elapsedMs = (System.nanoTime() - startNanos) / NANOS_PER_MILLI;
            boolean passed = queryResult.failedRows() == 0;

            logAuditResult(rule, passed, queryResult.totalRows(),
                    queryResult.failedRows(), elapsedMs);

            return new QualityCheckResult(
                    0, rule.ruleId(), rule.ruleName(), rule.tableName(),
                    rule.severity(), Instant.now(), passed,
                    queryResult.totalRows(), queryResult.failedRows(),
                    elapsedMs, passed ? null : buildErrorMessage(rule, queryResult, samples), rule.tableId(),
                    new QualityCheckResult.Measurement(rule, queryResult.sources(), false));
        } catch (GovernanceQueryException e) {
            long elapsedMs = (System.nanoTime() - startNanos) / NANOS_PER_MILLI;
            LOG.error("event=quality_rule_sql_failed ruleId={} ruleName={} sql={} executionTimeMs={}",
                    rule.ruleId(), rule.ruleName(), e.sql(), elapsedMs, e);
            throw e;
        }
    }

    private void validateExpression(DataQualityRule rule) {
        if (rule.checkExpression() == null || rule.checkExpression().isBlank()) {
            throw new GovernanceQueryException("",
                    "Rule '" + rule.ruleName() + "' has blank check expression");
        }
    }

    private QualityQueryResult runCountQuery(DataQualityRule rule) {
        return queryRunner.execute(request(rule, QualityQueryType.COUNTS, Map.of()), rule.executionIdentity());
    }

    private List<List<String>> runSampleQuery(DataQualityRule rule, QualityQueryResult counts) {
        var samples = queryRunner.execute(request(rule, QualityQueryType.SAMPLES, counts.sources()),
                rule.executionIdentity());
        if (!samples.sources().equals(counts.sources())
                || samples.failingSamples().size() != Math.min(counts.failedRows(), QualityQueryResult.MAX_SAMPLES)) {
            throw new GovernanceQueryException("", "Quality samples do not match the counted violations");
        }
        return samples.failingSamples();
    }

    private static QualityReadRequest request(DataQualityRule rule, QualityQueryType type,
            Map<String, SourceSnapshot> sources) {
        return new QualityReadRequest(rule.ruleId(), rule.catalogName(), rule.schemaName(), rule.tableName(),
                rule.tableId(), rule.checkExpression(), type, sources);
    }

    private String buildErrorMessage(DataQualityRule rule, QualityQueryResult result,
                                     List<List<String>> samples) {
        StringBuilder sb = new StringBuilder();
        sb.append("Rule '").append(rule.ruleName()).append("' failed: ");
        sb.append(result.failedRows()).append(" of ").append(result.totalRows());
        sb.append(" rows violate '").append(rule.checkExpression()).append("'");
        if (!samples.isEmpty()) {
            sb.append(". Sample violations: ").append(samples.size()).append(" rows");
        }
        return sb.toString();
    }

    private void logAuditResult(DataQualityRule rule, boolean passed,
                                long totalRows, long failedRows, long elapsedMs) {
        LOG.info("event=quality_rule_audit ruleId={} ruleName={} tableName={} "
                        + "passed={} totalRows={} failedRows={} executionTimeMs={}",
                rule.ruleId(), rule.ruleName(), rule.tableName(),
                passed, totalRows, failedRows, elapsedMs);
    }
}
