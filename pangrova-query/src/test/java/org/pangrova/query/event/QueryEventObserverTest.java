package org.pangrova.query.event;

import org.junit.jupiter.api.Test;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.event.QueryCompletedEvent;
import org.pangrova.query.api.event.QueryCreatedEvent;
import org.pangrova.query.api.event.QueryEventListener;
import org.pangrova.query.api.event.QueryStatistics;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class QueryEventObserverTest {
    @Test
    void dispatcherFaultIsolatesThrowingListener() {
        var captured = new java.util.ArrayList<QueryCompletedEvent>();
        QueryEventListener recording = new QueryEventListener() {
            @Override
            public void queryCompleted(QueryCompletedEvent event) {
                captured.add(event);
            }
        };
        QueryEventListener throwing = new QueryEventListener() {
            @Override
            public void queryCompleted(QueryCompletedEvent event) {
                throw new IllegalStateException("boom");
            }
        };
        // Throwing listener registered first must not suppress the next observer.
        QueryEventDispatcher dispatcher = QueryEventDispatcher.of(throwing, recording);

        QueryCompletedEvent event = new QueryCompletedEvent(
                "q-iso", "SELECT 2", "carol", QueryState.FINISHED,
                3_000L, 3_010L, QueryStatistics.wallTimeOnly(10L), Optional.empty());
        dispatcher.fireQueryCompleted(event);

        assertThat(captured).containsExactly(event);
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
}
