package org.pangrova.planner.incrementalquery;

import org.pangrova.planner.incrementalquery.enums.MergeOperator;

import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.RelBuilder;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link IncrementalAnalyzer} — analyzes DT defining queries
 * for incrementalizability and produces per-column merge strategies.
 */
class IncrementalAnalyzerTest {

    @Test
    void sumQueryIsIncrementalizable() {
        IncrementalAnalysis result = IncrementalAnalyzer.analyze(
                "SELECT category, SUM(amount) FROM orders GROUP BY category");

        assertThat(result.isIncrementalizable()).isTrue();
        assertThat(result.mergeStrategies()).hasSize(1);
        assertThat(result.mergeStrategies().get(0).mergeOperator()).isEqualTo(MergeOperator.SUM);
    }

    @Test
    void countQueryMergesViaSum() {
        IncrementalAnalysis result = IncrementalAnalyzer.analyze(
                "SELECT region, COUNT(*) FROM sales GROUP BY region");

        assertThat(result.isIncrementalizable()).isTrue();
        assertThat(result.mergeStrategies()).hasSize(1);
        assertThat(result.mergeStrategies().get(0).mergeOperator()).isEqualTo(MergeOperator.SUM);
    }

    @Test
    void minMaxQueryIsIncrementalizable() {
        IncrementalAnalysis result = IncrementalAnalyzer.analyze(
                "SELECT category, MIN(price), MAX(price) FROM products GROUP BY category");

        assertThat(result.isIncrementalizable()).isTrue();
        assertThat(result.mergeStrategies()).hasSize(2);
        assertThat(result.mergeStrategies().get(0).mergeOperator()).isEqualTo(MergeOperator.MIN);
        assertThat(result.mergeStrategies().get(1).mergeOperator()).isEqualTo(MergeOperator.MAX);
    }

    @Test
    void avgQueryDecomposesToSumCount() {
        IncrementalAnalysis result = IncrementalAnalyzer.analyze(
                "SELECT category, AVG(price) FROM products GROUP BY category");

        assertThat(result.isIncrementalizable()).isTrue();
        assertThat(result.mergeStrategies()).hasSize(1);
        assertThat(result.mergeStrategies().get(0).mergeOperator())
                .isEqualTo(MergeOperator.AVG_DECOMPOSE);
    }

    @Test
    void medianQueryIsNotIncrementalizable() {
        IncrementalAnalysis result = IncrementalAnalyzer.analyze(
                "SELECT category, MEDIAN(price) FROM products GROUP BY category");

        assertThat(result.isIncrementalizable()).isFalse();
        assertThat(result.reason()).contains("MEDIAN");
    }

    @Test
    void percentileQueryIsNotIncrementalizable() {
        IncrementalAnalysis result = IncrementalAnalyzer.analyze(
                "SELECT category, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY price) "
                        + "FROM products GROUP BY category");

        assertThat(result.isIncrementalizable()).isFalse();
        assertThat(result.reason()).contains("PERCENTILE_CONT");
    }

    @Test
    void noAggregationIsTriviallyIncrementalizable() {
        IncrementalAnalysis result = IncrementalAnalyzer.analyze(
                "SELECT * FROM orders WHERE status = 'ACTIVE'");

        assertThat(result.isIncrementalizable()).isTrue();
        assertThat(result.mergeStrategies()).isEmpty();
    }

    @Test
    void multipleAggregationsAllIncrementalizable() {
        IncrementalAnalysis result = IncrementalAnalyzer.analyze(
                "SELECT category, SUM(amount), COUNT(*), MIN(price), MAX(price) "
                        + "FROM orders GROUP BY category");

        assertThat(result.isIncrementalizable()).isTrue();
        assertThat(result.mergeStrategies()).hasSize(4);
    }

    @Test
    void calciteLogicalAggregateKeepsTheOwningMergeOperators() {
        var schema = Frameworks.createRootSchema(true);
        var builder = RelBuilder.create(Frameworks.newConfigBuilder().defaultSchema(schema).build());
        builder.values(new String[]{"category", "amount"}, "a", 10, "a", 20, "b", 5);
        var amount = builder.field("amount");
        var plan = builder.aggregate(builder.groupKey(builder.field("category")),
                builder.sum(false, "total", amount),
                builder.countStar("rows"),
                builder.min("minimum", amount),
                builder.max("maximum", amount),
                builder.aggregateCall(SqlStdOperatorTable.AVG, amount).as("mean")).build();

        var analysis = IncrementalAnalyzer.analyzeRelNode(plan);
        assertThat(analysis.isIncrementalizable()).isTrue();
        assertThat(analysis.mergeStrategies())
                .extracting(ColumnMergeStrategy::mergeOperator)
                .containsExactly(MergeOperator.SUM, MergeOperator.SUM, MergeOperator.MIN,
                        MergeOperator.MAX, MergeOperator.AVG_DECOMPOSE);
    }

    @Test
    void nullQueryThrowsNpe() {
        assertThatThrownBy(() -> IncrementalAnalyzer.analyze(null))
                .isInstanceOf(NullPointerException.class);
    }
}
