package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.testinfra.SourceFreeQueryFixture;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.runtime.QueryManager.OrdinaryQueryRetry;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedQueryRecoveryPlannerTest {
    @Test
    void exactDrainMustBeVisibleBeforeTouchingTheProtectedCompilerOrProvider() throws Exception {
        var votes = new AtomicInteger();
        var journal = (LiveReadCheckpointJournal) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] {LiveReadCheckpointJournal.class}, (proxy, method, values) -> {
                    assertThat(method.getName()).isEqualTo("observeOriginalResultFrontier");
                    assertThat(values[1]).isEqualTo("tenant");
                    votes.incrementAndGet();
                    return Optional.of(new Checkpoint(UUID.randomUUID(), new byte[] {1}, Map.of(), List.of(),
                            RecoveredTaskDrainOutcome.PENDING_RECEIPTS));
                });
        var session = SourceFreeQueryFixture.session("sql").withTenantId("tenant");
        var request = new QueryAcceptanceRequest(session.userIdentity().principal(), "a".repeat(64), "b".repeat(64));
        var accepted = QueryAcceptance.pending(request, session.queryId(), 60_000);
        var claim = new ExecutionAnchor(session.queryId(), "successor", "instance", 2, Instant.EPOCH,
                Instant.EPOCH.plusSeconds(60));
        var retry = new OrdinaryQueryRetry(accepted, request, "SELECT 1", session);
        assertThat(RetainedQueryRecoveryPlanner.prepare(claim, retry, journal, null, null,
                ignored -> { throw new AssertionError("No compilation before proving predecessor drain"); },
                ignored -> { throw new AssertionError("Unexpected fragment"); })).isEmpty();
        assertThat(votes.get()).isOne();
        var mismatched = new OrdinaryQueryRetry(accepted, request, "SELECT 1", session.withQueryId("different"));
        assertThatThrownBy(() -> RetainedQueryRecoveryPlanner.prepare(claim, mismatched, journal, null, null,
                ignored -> { throw new AssertionError("Unexpected compilation"); },
                ignored -> { throw new AssertionError("Unexpected fragment"); }))
                .hasMessageContaining("does not match");
        assertThat(votes.get()).isOne();
    }
}
