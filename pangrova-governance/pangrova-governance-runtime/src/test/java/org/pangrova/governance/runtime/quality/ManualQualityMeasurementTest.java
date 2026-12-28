package org.pangrova.governance.runtime.quality;

import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.exception.GovernanceQueryException;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityMeasurementPayload;
import org.pangrova.governance.api.quality.QualityQueryResult;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ManualQualityMeasurementTest {
    private static final QualityExecutionIdentity OWNER = new QualityExecutionIdentity("alice", "tenant");
    private static final DataQualityRule RULE = new DataQualityRule(79, "positive", "lake", "sales", "orders",
            "id > 0", Severity.ERROR, null, true, null, Instant.EPOCH, Instant.EPOCH, OWNER, UUID.randomUUID());
    private static final Map<String, SourceSnapshot> SOURCES =
            Map.of("lake.sales.orders", new SourceSnapshot("iceberg", "543"));

    @Test
    void actualSqlExecutorCapturesViolationsFromTheCountedVersion() {
        var reads = new ArrayList<QualityQueryType>();
        var payload = ManualQualityMeasurement.execute("parent", OWNER, 79, List.of(RULE), rule -> (request, identity) -> {
            assertThat(identity).isEqualTo(OWNER);
            assertThat(request.tableId()).isEqualTo(RULE.tableId());
            assertThat(request.expression()).isEqualTo(RULE.checkExpression());
            reads.add(request.type());
            if (request.type() == QualityQueryType.COUNTS) {
                assertThat(request.sources()).isEmpty();
                return new QualityQueryResult(3, 1, List.of(), SOURCES);
            }
            assertThat(request.sources()).isEqualTo(SOURCES);
            return new QualityQueryResult(1, 1, List.of(List.of("-2")), SOURCES);
        });
        assertThat(reads).containsExactly(QualityQueryType.COUNTS, QualityQueryType.SAMPLES);
        var original = QualityMeasurementPayload.verify(payload.bytes(), "parent", OWNER, 79, List.of(RULE)).results().get(0);
        assertThat(original.failedRows()).isOne();
        assertThat(original.passed()).isFalse();
        assertThat(original.totalRows()).isEqualTo(3);
        assertThat(original.measurement().sources()).isEqualTo(SOURCES);
    }

    @Test
    void foreignOwnerIsRejectedBeforeReadingAndChangedSamplesCannotBePublished() {
        var reads = new AtomicInteger();
        var other = new QualityExecutionIdentity("bob", OWNER.tenantId());
        assertThatThrownBy(() -> ManualQualityMeasurement.execute("parent", other, 79, List.of(RULE), rule -> (request, identity) -> {
            reads.incrementAndGet();
            return new QualityQueryResult(1, 0, List.of(), SOURCES);
        })).isInstanceOf(IllegalArgumentException.class);
        assertThat(reads).hasValue(0);
        assertThatThrownBy(() -> ManualQualityMeasurement.execute("parent", OWNER, 79, List.of(RULE), rule -> (request, identity) ->
                request.type() == QualityQueryType.COUNTS ? new QualityQueryResult(1, 1, List.of(), SOURCES)
                        : new QualityQueryResult(1, 1, List.of(List.of("-2")),
                                Map.of("lake.sales.orders", new SourceSnapshot("iceberg", "544")))))
                .isInstanceOf(GovernanceQueryException.class);
    }

    @Test
    void invalidLaterRuleFailsBeforeAnyReadsAndChildFailureNeverProducesAPartialBatch() {
        var another = new DataQualityRule(80, "minimum", "lake", "sales", "orders", "id > 2",
                Severity.WARNING, null, true, null, Instant.EPOCH, Instant.EPOCH, OWNER, RULE.tableId());
        var calls = new ArrayList<Long>();
        var rules = List.of(RULE, another);
        for (long revision : List.of(79L, 80L)) {
            assertThatThrownBy(() -> ManualQualityMeasurement.execute("parent", OWNER, revision, rules,
                    rule -> (request, identity) -> {
                        calls.add(request.ruleId());
                        if (request.ruleId() == 80) throw new GovernanceQueryException("", "child failed");
                        return new QualityQueryResult(2, 0, List.of(), SOURCES);
                    })).isInstanceOf(revision == 79 ? IllegalArgumentException.class : GovernanceQueryException.class);
            if (revision == 79) assertThat(calls).isEmpty();
        }
        assertThat(calls).containsExactly(79L, 80L);
        var payload = ManualQualityMeasurement.execute("parent", OWNER, 80, rules, rule -> (request, identity) ->
                new QualityQueryResult(2, 0, List.of(), SOURCES));
        assertThat(QualityMeasurementPayload.verify(payload.bytes(), "parent", OWNER, 80, rules).ruleIds())
                .containsExactly(79L, 80L);
    }
}
