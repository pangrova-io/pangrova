package org.pangrova.governance.quality.executor.sql;

import org.pangrova.governance.api.enums.QualityQueryType;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.exception.GovernanceQueryException;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityQueryResult;
import org.pangrova.governance.api.quality.QualityReadRequest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The governance layer preserves typed read identity and owns the count/sample execution policy. */
class SqlQualityRuleExecutorTest {
    private static final java.util.Map<String, org.pangrova.governance.api.lineage.SourceSnapshot> SOURCES =
            java.util.Map.of("catalog.schema.orders", new org.pangrova.governance.api.lineage.SourceSnapshot(
                    "iceberg", "123"));

    @Test
    void carriesIdentifiersAndPredicateAsDataAndSamplesOnlyViolations() {
        var calls = new ArrayList<QualityReadRequest>();
        var rule = rule("label = 'drop; -- union'", true);
        var executor = new SqlQualityRuleExecutor((request, subject) -> {
            assertThat(subject).isEqualTo(rule.executionIdentity());
            calls.add(request);
            return request.type() == QualityQueryType.COUNTS
                    ? new QualityQueryResult(4, 2, List.of(), SOURCES)
                    : new QualityQueryResult(2, 2, List.of(List.of("bad-one"), List.of("bad-two")), SOURCES);
        });
        var result = executor.execute(rule);
        assertThat(result.tableId()).isEqualTo(rule("unused", true).tableId());
        assertThat(result.passed()).isFalse();
        assertThat(result.totalRows()).isEqualTo(4);
        assertThat(result.failedRows()).isEqualTo(2);
        assertThat(result.errorMessage()).contains("Sample violations: 2 rows");
        assertThat(result.measurement().rule()).isEqualTo(rule);
        assertThat(result.measurement().sources()).isEqualTo(SOURCES);
        assertThat(result.measurement().definitionSha256()).matches("[a-f0-9]{64}");
        assertThat(result.measurement().includesAppend()).isFalse();
        assertThat(calls).extracting(QualityReadRequest::ruleId).containsExactly(rule.ruleId(), rule.ruleId());
        assertThat(calls.get(0).sources()).isEmpty();
        assertThat(calls.get(1).sources()).isEqualTo(SOURCES);
        assertThat(calls).hasSize(2).allSatisfy(request -> {
            assertThat(request.tableId()).isEqualTo(rule.tableId());
            assertThat(request.catalog()).isEqualTo("catalog with spaces");
            assertThat(request.schema()).isEqualTo("schema");
            assertThat(request.table()).isEqualTo("quoted\"table");
            assertThat(request.expression()).isEqualTo(rule.checkExpression());
        });
        assertThat(calls).extracting(QualityReadRequest::type).containsExactly(
                QualityQueryType.COUNTS, QualityQueryType.SAMPLES);
    }

    @Test
    void changedSourceOrMissingSampleCannotProduceAMeasuredFailure() {
        var rule = rule("amount > 0", true);
        for (var samples : List.of(
                new QualityQueryResult(1, 1, List.of(List.of("other")), java.util.Map.of()),
                new QualityQueryResult(0, 0, List.of(), SOURCES))) {
            var executor = new SqlQualityRuleExecutor((request, subject) ->
                    request.type() == QualityQueryType.COUNTS
                            ? new QualityQueryResult(4, 1, List.of(), SOURCES) : samples);
            assertThatThrownBy(() -> executor.execute(rule))
                    .isInstanceOf(GovernanceQueryException.class).hasMessageContaining("counted violations");
        }
    }

    @Test
    void passingCountsDoNotIssueASampleRead() {
        var calls = new ArrayList<QualityReadRequest>();
        var executor = new SqlQualityRuleExecutor((request, subject) -> {
            calls.add(request);
            return new QualityQueryResult(12, 0, List.of(), java.util.Map.of());
        });
        assertThat(executor.execute(rule("amount > 0", true)).passed()).isTrue();
        assertThat(calls).hasSize(1);
    }

    @Test
    void disabledAndBlankRulesNeverReachQueryAdmission() {
        var executor = new SqlQualityRuleExecutor((request, subject) -> {
            throw new AssertionError("Invalid rule reached query admission");
        });
        assertThatThrownBy(() -> executor.execute(rule("col > 0", false)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> rule(" ", true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("checkExpression");
    }

    @Test
    void adapterValidationFailurePropagatesWithoutFabricatedCounts() {
        var executor = new SqlQualityRuleExecutor((request, subject) -> {
            throw new GovernanceQueryException(request.expression(), "invalid scalar expression");
        });
        assertThatThrownBy(() -> executor.execute(rule("col IN (SELECT col FROM other)", true)))
                .isInstanceOf(GovernanceQueryException.class).hasMessage("invalid scalar expression");
    }

    @Test
    void invalidMetricsAndOversizedSamplesCannotCountAsEvidence() {
        assertThatThrownBy(() -> new QualityQueryResult(1, 2, List.of(), java.util.Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new QualityQueryResult(40, 20,
                java.util.Collections.nCopies(QualityQueryResult.MAX_SAMPLES + 1, List.of("failure")), java.util.Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
        var row = new ArrayList<String>();
        row.add(null);
        var result = new QualityQueryResult(1, 1, List.of(row), java.util.Map.of());
        row.set(0, "changed");
        assertThat(result.failingSamples().get(0)).containsExactly((String) null);
    }

    private static DataQualityRule rule(String expression, boolean enabled) {
        return new DataQualityRule(1, "rule", "catalog with spaces", "schema", "quoted\"table", expression,
                Severity.ERROR, "message", enabled, null, Instant.now(), Instant.now(),
                new QualityExecutionIdentity("owner", "tenant"),
                java.util.UUID.fromString("00000000-0000-0000-0000-000000000001"));
    }
}
