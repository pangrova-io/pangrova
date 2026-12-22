package org.pangrova.coordinator.query;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("integration")
class QueryJournalLiveReadCheckpointIntegrationTest {
    @Test
    void onlyOriginalExplicitKeyAcceptanceReceivesTheBoundCheckpointWriter() throws Exception {
        var db = SharedPostgresContainer.isolatedDataSource("checkpoint_admission_writer");
        Flyway.configure().dataSource(db).locations("classpath:db/migration").load().migrate();
        var anchors = new JdbcExecutionAnchorStore(db);
        var ttl = Duration.ofMinutes(1);
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 50, 20, 24, 50_000))) {
            var lifecycle = new QueryJournalLifecycle(journal);
            lifecycle.setOwner("coordinator");
            var unqualified = anchors.tryAcquire("ordinary", "coordinator", "original-incarnation", ttl).orElseThrow();
            var ordinaryState = state(unqualified);
            var ordinaryRequest = new QueryAcceptanceRequest("reader", "d".repeat(64), "f".repeat(64));
            assertThat(lifecycle.accept(unqualified.executionId(), "SELECT 1", session(unqualified), ordinaryState,
                    ordinaryRequest, 60_000, unqualified).newExecution()).isTrue();
            assertThat(ordinaryState.liveReadCheckpointPermit()).isEmpty();

            var original = anchors.tryAcquire("original", "coordinator", "original-incarnation", ttl).orElseThrow();
            var retry = new QueryAcceptanceRequest("reader", "a".repeat(64), "f".repeat(64));
            var state = state(original);
            assertThat(lifecycle.acceptRecoverableRead(original.executionId(), "SELECT 1", session(original), state, retry,
                    60_000, original).newExecution()).isTrue();
            var bound = state.liveReadCheckpointPermit().orElseThrow();
            assertThat(bound.freeze().test(new byte[] {1, 2, 3})).isTrue();

            var replay = anchors.tryAcquire("replay-candidate", "coordinator", "original-incarnation", ttl)
                    .orElseThrow();
            var replayState = state(replay);
            assertThat(lifecycle.acceptRecoverableRead(replay.executionId(), "SELECT 1", session(replay), replayState, retry,
                    60_000, replay).newExecution()).isFalse();
            assertThat(replayState.liveReadCheckpointPermit()).isEmpty();

            var implicit = anchors.tryAcquire("implicit", "coordinator", "original-incarnation", ttl).orElseThrow();
            var implicitState = state(implicit);
            var request = new QueryAcceptanceRequest("reader", "b".repeat(64), "f".repeat(64), null, false);
            assertThat(lifecycle.acceptRecoverableRead(implicit.executionId(), "SELECT 1", session(implicit),
                    implicitState, request, 60_000, implicit).newExecution()).isTrue();
            assertThat(implicitState.liveReadCheckpointPermit()).isEmpty();

            assertThat(anchors.yield(original)).isTrue();
            var replacement = anchors.tryAcquire(original.executionId(), "coordinator", "other-incarnation", ttl)
                    .orElseThrow();
            assertThat(bound.freeze().test(new byte[] {1, 2, 3})).isFalse();
            var readBack = journal.observeLiveReadCheckpoint(replacement, "tenant", retry).orElseThrow();
            assertThat(readBack.eventId()).isEqualTo(bound.eventId());
            assertThat(readBack.bytes()).containsExactly(1, 2, 3);
        }
    }

    private static QueryStateMachine state(ExecutionAnchor original) {
        var state = new QueryStateMachine();
        state.bindJournalGrant(original);
        return state;
    }

    private static QuerySession session(ExecutionAnchor original) {
        return new QuerySession(original.executionId(), Map.of(),
                new UserIdentity("reader", Set.of(), Map.of(), Instant.EPOCH), "tenant",
                Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()),
                Map.of(), false, OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }
}
