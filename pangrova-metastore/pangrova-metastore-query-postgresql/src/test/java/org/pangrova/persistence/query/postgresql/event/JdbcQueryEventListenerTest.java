package org.pangrova.persistence.query.postgresql.event;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import javax.sql.DataSource;

import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.event.QueryCompletedEvent;
import org.pangrova.query.api.event.QueryCreatedEvent;
import org.pangrova.query.api.event.QueryEventListener;
import org.pangrova.query.api.event.QueryStatistics;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import static org.assertj.core.api.Assertions.assertThat;
import org.pangrova.query.event.QueryEventDispatcher;

/**
 * Validates the durable EventListener contract (#181): a completed query fired through
 * {@link JdbcQueryEventListener} is persisted to {@code query_events} and read back
 * across a fresh connection, and {@link QueryEventDispatcher} fault-isolates listeners.
 */
class JdbcQueryEventListenerTest {

    private DataSource dataSource;
    private JdbcQueryEventListener listener;

    @BeforeEach
    void setUp() throws java.sql.SQLException {
        dataSource = MigratedPostgres.create();
        listener = new JdbcQueryEventListener(dataSource);
    }

    @Test
    void persistsAndReadsBackCompletedEvent() {
        QueryStatistics stats = new QueryStatistics(120L, 80L, 1_000L, 4_096L);
        QueryCompletedEvent event = new QueryCompletedEvent(
                "q-1", "SELECT 1", "alice", QueryState.FINISHED,
                1_000L, 1_120L, stats, Optional.empty());

        listener.queryCompleted(event);

        // Read back through a fresh listener over the same data source to prove durability.
        Optional<QueryCompletedEvent> read =
                new JdbcQueryEventListener(dataSource).findByQueryId("q-1");
        assertThat(read).isPresent();
        QueryCompletedEvent e = read.get();
        assertThat(e.queryId()).isEqualTo("q-1");
        assertThat(e.sql()).isEqualTo("SELECT 1");
        assertThat(e.principal()).isEqualTo("alice");
        assertThat(e.finalState()).isEqualTo(QueryState.FINISHED);
        assertThat(e.succeeded()).isTrue();
        assertThat(e.statistics().wallTimeMillis()).isEqualTo(120L);
        assertThat(e.statistics().cpuTimeMillis()).isEqualTo(80L);
        assertThat(e.statistics().totalRows()).isEqualTo(1_000L);
        assertThat(e.statistics().totalBytes()).isEqualTo(4_096L);
        assertThat(e.failureMessage()).isEmpty();
    }

    @Test
    void persistsFailureMessage() {
        QueryCompletedEvent event = new QueryCompletedEvent(
                "q-fail", "SELECT bad", "bob", QueryState.FAILED,
                2_000L, 2_050L, QueryStatistics.wallTimeOnly(50L),
                Optional.of("table not found"));

        listener.queryCompleted(event);

        QueryCompletedEvent e = listener.findByQueryId("q-fail").orElseThrow();
        assertThat(e.succeeded()).isFalse();
        assertThat(e.finalState()).isEqualTo(QueryState.FAILED);
        assertThat(e.failureMessage()).contains("table not found");
    }

    @Test
    void unmeasuredCountersPersistAsAbsentRatherThanZero() {
        // The Coordinator proves only its own wall time here; storing 0 would claim the query consumed
        // no CPU and returned no rows, which no later reader can distinguish from a real measurement.
        QueryCompletedEvent event = new QueryCompletedEvent(
                "q-absent", "SELECT * FROM wide", "carol", QueryState.FINISHED,
                3_000L, 3_250L, QueryStatistics.wallTimeOnly(250L), Optional.empty());

        listener.queryCompleted(event);

        QueryStatistics restored = listener.findByQueryId("q-absent").orElseThrow().statistics();
        assertThat(restored.wallTimeMillis()).isEqualTo(250L);
        assertThat(restored.cpuTimeMillis()).isNull();
        assertThat(restored.totalRows()).isNull();
        assertThat(restored.totalBytes()).isNull();
    }

    @Test
    void cancellationRemainsDistinctAcrossFreshConnection() {
        QueryCompletedEvent event = new QueryCompletedEvent(
                "q-cancel", "SELECT 1", "alice", QueryState.CANCELLED,
                2_000L, 2_050L, QueryStatistics.wallTimeOnly(50L), Optional.empty());
        listener.queryCompleted(event);
        QueryCompletedEvent restored = new JdbcQueryEventListener(dataSource)
                .findByQueryId("q-cancel").orElseThrow();
        assertThat(restored.finalState()).isEqualTo(QueryState.CANCELLED);
        assertThat(restored.succeeded()).isFalse();
        assertThat(restored.failureMessage()).isEmpty();
    }

    @Test
    void findByQueryIdReturnsEmptyWhenAbsent() {
        assertThat(listener.findByQueryId("missing")).isEmpty();
    }

    @Test
    void dispatcherFaultIsolatesThrowingListener() {
        JdbcQueryEventListener persisting = this.listener;
        QueryEventListener throwing = new QueryEventListener() {
            @Override
            public void queryCompleted(QueryCompletedEvent event) {
                throw new IllegalStateException("boom");
            }
        };
        // Throwing listener registered first must not suppress the persisting one.
        QueryEventDispatcher dispatcher = QueryEventDispatcher.of(throwing, persisting);

        QueryCompletedEvent event = new QueryCompletedEvent(
                "q-iso", "SELECT 2", "carol", QueryState.FINISHED,
                3_000L, 3_010L, QueryStatistics.wallTimeOnly(10L), Optional.empty());
        dispatcher.fireQueryCompleted(event);

        assertThat(persisting.findByQueryId("q-iso")).isPresent();
    }

    @Test
    void dispatcherIsEmptyReportsRegistration() {
        assertThat(new QueryEventDispatcher(List.of()).isEmpty()).isTrue();
        QueryEventDispatcher d = new QueryEventDispatcher(List.of());
        d.register(new QueryEventListener() { });
        assertThat(d.isEmpty()).isFalse();
    }

    @Test
    void dispatcherFiresCreatedEvent() {
        QueryCreatedEvent[] captured = new QueryCreatedEvent[1];
        QueryEventListener capturing = new QueryEventListener() {
            @Override
            public void queryCreated(QueryCreatedEvent event) {
                captured[0] = event;
            }
        };
        QueryEventDispatcher.of(capturing).fireQueryCreated(
                new QueryCreatedEvent("q-c", "SELECT 3", "dave", 4_000L));
        assertThat(captured[0]).isNotNull();
        assertThat(captured[0].queryId()).isEqualTo("q-c");
        assertThat(captured[0].principal()).isEqualTo("dave");
    }

    // ── Security denial routing test (Task 181) ──

    @Test
    void dispatcherFiresSecurityDeniedAsFailedQueryEvent() {
        QueryCompletedEvent[] captured = new QueryCompletedEvent[1];
        QueryEventListener capturing = new QueryEventListener() {
            @Override
            public void queryCompleted(QueryCompletedEvent event) {
                captured[0] = event;
            }
        };
        QueryEventDispatcher dispatcher = QueryEventDispatcher.of(capturing);
        dispatcher.fireSecurityDenied("q-denied", "alice", "Table access denied");

        assertThat(captured[0]).isNotNull();
        assertThat(captured[0].queryId()).isEqualTo("q-denied");
        assertThat(captured[0].principal()).isEqualTo("alice");
        assertThat(captured[0].succeeded()).isFalse();
        assertThat(captured[0].failureMessage()).contains("Table access denied");
    }

    @Test
    void fullQueryHistoryPersistence() {
        QueryStatistics stats = new QueryStatistics(200L, 150L, 5_000L, 20_480L);
        listener.queryCompleted(new QueryCompletedEvent(
                "q-profile", "SELECT * FROM orders", "alice",
                QueryState.FINISHED, 1_000L, 1_200L, stats, Optional.empty()));

        QueryCompletedEvent restored = listener.findByQueryId("q-profile").orElseThrow();
        assertThat(restored.sql()).isEqualTo("SELECT * FROM orders");
        assertThat(restored.statistics().wallTimeMillis()).isEqualTo(200L);
        assertThat(restored.statistics().cpuTimeMillis()).isEqualTo(150L);
        assertThat(restored.statistics().totalRows()).isEqualTo(5_000L);
        assertThat(restored.statistics().totalBytes()).isEqualTo(20_480L);
    }
}
