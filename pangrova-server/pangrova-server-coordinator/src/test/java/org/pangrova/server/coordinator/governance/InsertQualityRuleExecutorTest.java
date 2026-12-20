package org.pangrova.server.coordinator.governance;

import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.value.TypedRow;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InsertQualityRuleExecutorTest {
    private static final UUID TABLE = UUID.randomUUID();
    private static final List<TypedRow> ROWS = List.of(
            TypedRow.builder().putLong("id", Long.MIN_VALUE).build(),
            TypedRow.builder().putLong("id", Long.MAX_VALUE).build(),
            TypedRow.builder().put("id", new ColumnValue.NullValue()).build());

    @Test
    void evaluatesSignedIntegerComparisonsExactlyAndCountsUnknownAsFailure() {
        var measured = run("id > 9007199254740993");
        assertThat(measured.passed()).isFalse();
        assertThat(measured.totalRows()).isEqualTo(5);
        assertThat(measured.failedRows()).isEqualTo(2);
        assertThat(measured.errorMessage()).contains("scope=COMMITTED_AND_APPEND")
                .doesNotContain(Long.toString(Long.MIN_VALUE), Long.toString(Long.MAX_VALUE));
        assertThat(run("-1 > id").failedRows()).isEqualTo(2);
        assertThat(run("id IS NULL").failedRows()).isEqualTo(2);
        assertThat(run("id IS NOT NULL").failedRows()).isEqualTo(1);
        assertThat(run("id = id").failedRows()).isEqualTo(1);
    }

    @Test
    void rejectsOverflowAndNeverRewritesACommittedViolationOrAuthorizationFailure() {
        var rule = rule("id > 0");
        var overflowing = new InsertQualityRuleExecutor(r -> count(Long.MAX_VALUE, 0), () -> ROWS, "query");
        assertThatThrownBy(() -> overflowing.execute(rule)).isInstanceOf(ArithmeticException.class);
        var failing = new InsertQualityRuleExecutor(r -> count(2, 1),
                () -> { throw new AssertionError("should not inspect input"); }, "query");
        var result = failing.execute(rule);
        assertThat(result.totalRows()).isEqualTo(2);
        assertThat(result.failedRows()).isOne();
        assertThat(result.errorMessage()).contains("scope=COMMITTED_ONLY", "existing violation");
        var unavailable = new InsertQualityRuleExecutor(r -> { throw new IllegalStateException("denied"); },
                () -> { throw new AssertionError("should not inspect input"); }, "query");
        assertThatThrownBy(() -> unavailable.execute(rule)).hasMessage("denied");
    }

    @Test
    void doesNotClaimCoverageForUnprovenInputOrAnUnsupportedPredicate() {
        for (String sql : List.of("id + 1 > 0", "CAST(id AS INTEGER) > 0", "id > 0.5", "missing > 0")) {
            var result = run(sql);
            assertThat(result.passed()).isTrue();
            assertThat(result.totalRows()).isEqualTo(2);
            assertThat(result.errorMessage()).isEqualTo("scope=COMMITTED_ONLY");
        }
        var unproven = new InsertQualityRuleExecutor(r -> count(2, 0), List::of, "query");
        assertThat(unproven.execute(rule("id > 0")).errorMessage()).isEqualTo("scope=COMMITTED_ONLY");
        var closed = new InsertQualityRuleExecutor(r -> count(2, 0), () -> List.of(ROWS.get(1)), "query");
        var accepted = closed.execute(rule("id > 0"));
        assertThat(accepted.passed()).isTrue();
        assertThat(accepted.totalRows()).isEqualTo(3);
        assertThat(accepted.errorMessage()).isEqualTo("scope=COMMITTED_AND_APPEND");
    }

    private static QualityCheckResult run(String expression) {
        return new InsertQualityRuleExecutor(r -> count(2, 0), () -> ROWS, "query").execute(rule(expression));
    }

    private static DataQualityRule rule(String expression) {
        return new DataQualityRule(1, "positive", "catalog", "schema", "events", expression,
                Severity.ERROR, null, true, null, Instant.EPOCH, Instant.EPOCH,
                new QualityExecutionIdentity("author", "tenant"), TABLE);
    }

    private static QualityCheckResult count(long total, long failed) {
        return new QualityCheckResult(0, 1, "positive", "events", Severity.ERROR, Instant.EPOCH,
                failed == 0, total, failed, 1, failed == 0 ? null : "existing violation", TABLE);
    }
}
