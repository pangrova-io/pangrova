package org.pangrova.persistence.materialization.postgresql;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GcLedgerEntry;
import org.pangrova.materialization.api.enums.GcState;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcMaterializationGenerationGcTest extends ContainerTestBase {
    @Test
    void scanCursorSurvivesRepositoryReopenAndWrapsPastProtectedRows() throws Exception {
        verifyScan(MigratedPostgres.create());
    }

    @Test
    void originalPendingCollectionDecisionReopensAcrossIndependentRepositories() throws Exception {
        verifyPendingReplay(MigratedPostgres.create());
    }

    @Test
    void revokedEpochAtLockedDropLeavesTheOriginalPendingDecisionReplayable() throws Exception {
        verifyRevokedDrop(MigratedPostgres.create());
    }

    static void verifyRevokedDrop(DataSource source) throws Exception {
        JdbcMaterializationRepositoryTest.verifySuccessiveScheduledPublications(source);
        Instant now = Instant.now().plusSeconds(60).truncatedTo(ChronoUnit.MICROS);
        var first = new JdbcMaterializationRepository(source);
        var generation = first.findCollectableGenerations(now, now, 10).get(0);
        var entry = first.beginGcDecision(generation, GcLedgerEntry.pending(generation.id(), "owner test", now))
                .orElseThrow();
        var actor = new org.pangrova.materialization.api.domain.Principal("system:materialization-gc");
        var event = new org.pangrova.materialization.api.port.MaterializationEvent(
                java.util.UUID.randomUUID().toString(),
                org.pangrova.materialization.api.enums.MaterializationEventType.GC_COLLECTED,
                generation.object(), Optional.empty(), Optional.of(generation.producingAttempt()),
                Optional.of(generation.id()), Optional.empty(), actor, actor, "owner test", now);
        assertThatThrownBy(() -> first.collectGeneration(generation, entry, event, () -> {
            throw new java.util.concurrent.CancellationException("retired epoch");
        })).isInstanceOf(java.util.concurrent.CancellationException.class);
        var second = new JdbcMaterializationRepository(source);
        assertThat(second.beginGcDecision(generation, GcLedgerEntry.pending(generation.id(), "owner test", now)))
                .contains(entry);
        var drops = new java.util.concurrent.atomic.AtomicInteger();
        assertThat(second.collectGeneration(generation, entry, event, drops::incrementAndGet)).isTrue();
        assertThat(drops.get()).isOne();
        assertThat(second.findGcHistory(generation.object().tenant(), Optional.of(generation.object()), 10))
                .anyMatch(item -> item.state() == GcState.APPLIED);
    }

    static void verifyPendingReplay(DataSource source) throws Exception {
        JdbcMaterializationRepositoryTest.verifySuccessiveScheduledPublications(source);
        Instant future = Instant.now().plusSeconds(60).truncatedTo(ChronoUnit.MICROS);
        var owner = new JdbcMaterializationRepository(source);
        var generation = owner.findCollectableGenerations(future, future, 10).get(0);
        String evidence = "state=" + generation.state().name() + " attempt=" + generation.producingAttempt().value()
                + " table=" + generation.physicalTable().qualifiedName();
        var failed = GcLedgerEntry.pending(generation.id(), evidence, future.minusSeconds(10));
        owner.recordGcDecision(failed);
        owner.updateGcDecision(failed.entryId(), GcState.FAILED, future.minusSeconds(9));
        var peer = new JdbcMaterializationRepository(source);
        GcLedgerEntry original;
        var callers = Executors.newFixedThreadPool(2);
        try {
            var first = callers.submit(() -> owner.beginGcDecision(generation,
                    GcLedgerEntry.pending(generation.id(), evidence, future.minusSeconds(5))).orElseThrow());
            var second = callers.submit(() -> peer.beginGcDecision(generation,
                    GcLedgerEntry.pending(generation.id(), evidence, future.minusSeconds(5))).orElseThrow());
            original = first.get(30, TimeUnit.SECONDS);
            assertThat(second.get(30, TimeUnit.SECONDS)).isEqualTo(original);
        } finally {
            callers.shutdownNow();
        }
        var reopened = new JdbcMaterializationRepository(source);
        assertThat(reopened.beginGcDecision(generation, GcLedgerEntry.pending(generation.id(), evidence, future)))
                .contains(original);
        assertThat(reopened.findGcHistory(generation.object().tenant(), Optional.of(generation.object()), 10))
                .hasSize(2).extracting(entry -> entry.entryId()).containsExactly(original.entryId(), failed.entryId());
    }

    static void verifyScan(DataSource source) throws Exception {
        JdbcMaterializationRepositoryTest.verifySuccessiveScheduledPublications(source);
        Instant future = Instant.now().plusSeconds(60);
        var repository = new JdbcMaterializationRepository(source);
        var retired = repository.findCollectableGenerations(future, future, 10).stream()
                .sorted(Comparator.comparing(generation -> generation.id().value().toString())).toList();
        assertThat(retired).hasSize(2);
        var protectedId = retired.get(0).id();
        var eligibleId = retired.get(1).id();
        var hold = ReaderId.refreshAttempt(AttemptId.random());
        repository.pinReader(new ReaderPin(protectedId, hold, "refresh",
                future.minusSeconds(2), future.minusSeconds(3)));
        assertThatThrownBy(() -> repository.scanGenerationGcPage(future, future, 0))
                .isInstanceOf(IllegalArgumentException.class);
        var first = repository.scanGenerationGcPage(future, future, 1);
        assertThat(first.visited()).isOne();
        assertThat(first.lastVisited()).contains(protectedId);
        assertThat(first.upper()).contains(eligibleId);
        assertThat(first.candidates()).isEmpty();
        assertThat(first.exhausted()).isFalse();

        var peer = new JdbcMaterializationRepository(source);
        assertThat(peer.scanGenerationGcPage(future, future, 1)).isEqualTo(first);
        assertThat(repository.completeGenerationGcPage(first)).isTrue();
        assertThat(peer.completeGenerationGcPage(first)).isFalse();
        var next = peer.scanGenerationGcPage(future, future, 1);
        assertThat(next.visited()).isOne();
        assertThat(next.upper()).contains(eligibleId);
        assertThat(next.candidates()).extracting(Generation::id).containsExactly(eligibleId);
        assertThat(next.exhausted()).isTrue();
        assertThat(peer.completeGenerationGcPage(next)).isTrue();

        var reopened = new JdbcMaterializationRepository(source);
        reopened.releaseReaderPins(hold);
        var wrapped = reopened.scanGenerationGcPage(future, future, 10);
        assertThat(wrapped.visited()).isEqualTo(2);
        assertThat(wrapped.candidates()).extracting(Generation::id)
                .containsExactlyElementsOf(List.<GenerationId>of(protectedId, eligibleId));
        assertThat(wrapped.exhausted()).isTrue();
        assertThat(reopened.completeGenerationGcPage(wrapped)).isTrue();
    }
}
