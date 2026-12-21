package org.pangrova.planner.analysis;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;

import org.junit.jupiter.api.Test;
import org.pangrova.planner.cost.StatisticsBasedCostEstimator;
import org.pangrova.planner.statistics.CardinalityFeedbackStore;
import org.pangrova.planner.api.statistics.ColumnStatistics;
import org.pangrova.planner.statistics.PlannerTableStatistics;
import org.pangrova.planner.statistics.StatisticsCollector;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class LiveStatisticsOwnershipTest {
    @Test
    void estimatesObserveUpdatesThroughTheOriginalStatisticsAndFeedbackOwners() {
        var statistics = statistics(100);
        var feedback = new CardinalityFeedbackStore();
        var estimator = new StatisticsBasedCostEstimator(statistics, null, null, feedback);
        assertThat(estimator.estimateRowCount(new QualifiedTableName("test", "db", "documents"))).isEqualTo(100);
        statistics.putStatistics(new QualifiedTableName("test", "db", "documents"), snapshot(200));
        assertThat(estimator.estimateRowCount(new QualifiedTableName("test", "db", "documents"))).isEqualTo(200);
        feedback.record(new QualifiedTableName("test", "db", "documents").canonicalKey(), 200, 1000);
        assertThat(estimator.estimateRowCount(new QualifiedTableName("test", "db", "documents"))).isEqualTo(1000);
    }

    private static StatisticsCollector statistics(long rows) {
        var statistics = new StatisticsCollector();
        statistics.putStatistics(new QualifiedTableName("test", "db", "documents"), snapshot(rows));
        return statistics;
    }

    private static PlannerTableStatistics snapshot(long rows) {
        return new PlannerTableStatistics(new QualifiedTableName("test", "db", "documents"), Map.of("id", new ColumnStatistics(
                rows, 0, 0L, 10L, 10, 8, Optional.empty(), 1)), Instant.EPOCH);
    }
}
