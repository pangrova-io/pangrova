package org.pangrova.query.event;

import org.pangrova.query.api.event.QueryCompletedEvent;
import org.pangrova.query.api.event.QueryCreatedEvent;
import org.pangrova.query.api.event.QueryStatistics;
import org.pangrova.query.api.event.QueryEventListener;

import org.pangrova.query.api.enums.QueryState;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Tests for the Event Listener SPI family (G-SPI-08).
 */
class EventListenerSpiTest {

    // ── QueryEventListener default methods ──

    @Test
    void defaultListenerMethodsAreNoOps() {
        QueryEventListener listener = new QueryEventListener() {};

        assertThatCode(() -> listener.queryCreated(
                new QueryCreatedEvent("q1", "SELECT 1", "admin", System.currentTimeMillis())))
                .doesNotThrowAnyException();

        assertThatCode(() -> listener.queryCompleted(
                new QueryCompletedEvent("q1", "SELECT 1", "admin",
                        QueryState.FINISHED, 100, 200,
                        QueryStatistics.wallTimeOnly(100), Optional.empty())))
                .doesNotThrowAnyException();
    }

    @Test
    void customListenerReceivesLifecycleEvents() {
        List<String> events = new ArrayList<>();

        QueryEventListener listener = new QueryEventListener() {
            @Override
            public void queryCreated(QueryCreatedEvent event) {
                events.add("created:" + event.queryId());
            }

            @Override
            public void queryCompleted(QueryCompletedEvent event) {
                events.add("completed:" + event.queryId());
            }
        };

        listener.queryCreated(
                new QueryCreatedEvent("q1", "SELECT 1", "admin", 1000));
        listener.queryCompleted(
                new QueryCompletedEvent("q1", "SELECT 1", "admin",
                        QueryState.FINISHED, 1000, 1100,
                        new QueryStatistics(100L, 50L, 500L, 2048L), Optional.empty()));

        assertThat(events).containsExactly("created:q1", "completed:q1");
    }

    @Test
    void wallTimeOnlyLeavesEveryOtherCounterAbsent() {
        QueryStatistics stats = QueryStatistics.wallTimeOnly(75L);

        assertThat(stats.wallTimeMillis()).isEqualTo(75L);
        assertThat(stats.cpuTimeMillis()).isNull();
        assertThat(stats.totalRows()).isNull();
        assertThat(stats.totalBytes()).isNull();
    }

    @Test
    void committedRowsAreCarriedWithoutClaimingCpuOrBytes() {
        QueryStatistics stats = QueryStatistics.wallTimeAndCommittedRows(90L, 12L);

        assertThat(stats.totalRows()).isEqualTo(12L);
        assertThat(stats.cpuTimeMillis()).isNull();
        assertThat(stats.totalBytes()).isNull();
    }
}
