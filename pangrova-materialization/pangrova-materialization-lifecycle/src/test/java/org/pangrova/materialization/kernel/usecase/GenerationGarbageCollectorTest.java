package org.pangrova.materialization.kernel.usecase;

import org.pangrova.materialization.api.enums.GcState;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.materialization.kernel.InMemoryMaterializationRepository;
import org.pangrova.materialization.kernel.MaterializationTestFixtures;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.GcLedgerEntry;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.execution.api.identity.QueryId;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.port.Clock;
import org.pangrova.materialization.api.port.MaterializationEvent;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.port.PhysicalGenerationStore;
import org.pangrova.materialization.usecase.GcPolicy;
import org.pangrova.materialization.usecase.GcReport;
import org.pangrova.materialization.usecase.GenerationGarbageCollector;

class GenerationGarbageCollectorTest {

    private static final Instant NOW = MaterializationTestFixtures.NOW;
    private static final Duration RETENTION = Duration.ofHours(1);
    private static final SourceVector VECTOR = MaterializationTestFixtures.vector(
            MaterializationTestFixtures.source("orders"));

    private static final GenerationId HEAD_ID = generationId("d1");
    private static final GenerationId RETIRED_ID = generationId("d2");
    private static final GenerationId CANDIDATE_ID = generationId("d3");
    private static final GenerationId QUARANTINED_ID = generationId("d4");
    private static final GenerationId BASE_ID = generationId("d5");
    private static final GenerationId DEPENDENT_ID = generationId("d6");

    private static final AttemptId HEAD_ATTEMPT = attemptId("e1");
    private static final AttemptId RETIRED_ATTEMPT = attemptId("e2");
    private static final AttemptId ABANDONED_ATTEMPT = attemptId("e3");
    private static final AttemptId QUARANTINED_ATTEMPT = attemptId("e4");
    private static final AttemptId BUILDING_ATTEMPT = attemptId("e5");

    private InMemoryMaterializationRepository repository;
    private RecordingStore store;
    private GenerationGarbageCollector collector;
    private MaterializationObject object;

    @BeforeEach
    void setUp() {
        repository = new InMemoryMaterializationRepository(new FixedClock(NOW));
        store = new RecordingStore();
        collector = new GenerationGarbageCollector(repository, store, new FixedClock(NOW));
        object = MaterializationTestFixtures.creating(
                MaterializationKind.DYNAMIC_TABLE, RefreshMode.FULL);
        repository.putObject(object);
    }

    @Test
    void eachPassObservesOneExpiredQueryPinBatchWithoutCollectingPublishedGeneration() {
        repository.putObject(object.publish(HEAD_ID, 0, NOW));
        repository.putGeneration(published(HEAD_ID, HEAD_ATTEMPT, candidateTable(1), NOW));
        for (int i = 0; i < 1025; i++) {
            repository.pinReader(new ReaderPin(HEAD_ID, ReaderId.query(new QueryId("expired-" + i)),
                    "reader", NOW.minusSeconds(1), NOW.minusSeconds(2)));
        }
        var refresh = ReaderId.refreshAttempt(AttemptId.random());
        repository.pinReader(new ReaderPin(HEAD_ID, refresh, "refresh",
                NOW.minusSeconds(1), NOW.minusSeconds(2)));
        var live = ReaderId.query(new QueryId("live"));
        repository.pinReader(new ReaderPin(HEAD_ID, live, "reader", NOW.plusSeconds(30), NOW));

        var first = collector.runOnce(new GcPolicy(RETENTION, 10));
        assertThat(first.expiredQueryPins()).isEqualTo(1024);
        assertThat(first.collected()).isZero();
        assertThat(repository.findReaderPins(HEAD_ID)).hasSize(3);
        var next = collector.runOnce(new GcPolicy(RETENTION, 10));
        assertThat(next.expiredQueryPins()).isOne();
        assertThat(next.collected()).isZero();
        assertThat(repository.findReaderPins(HEAD_ID)).extracting(ReaderPin::reader)
                .containsExactlyInAnyOrder(refresh, live);
        assertThat(store.dropped).isEmpty();
    }

    @Test
    void staleEpochBeforePhysicalDropPreservesPendingDecisionForReplay() {
        repository.putObject(object.publish(HEAD_ID, 0, NOW));
        repository.putGeneration(published(HEAD_ID, HEAD_ATTEMPT, candidateTable(1), NOW));
        repository.putGeneration(published(RETIRED_ID, RETIRED_ATTEMPT, candidateTable(0),
                NOW.minus(Duration.ofHours(2))).retire());
        var policy = new GcPolicy(RETENTION, 10);
        assertThatThrownBy(() -> collector.runOnce(policy, () -> {
            if (!repository.gcLedger().isEmpty()) {
                throw new java.util.concurrent.CancellationException("retired original lease");
            }
        })).isInstanceOf(java.util.concurrent.CancellationException.class);
        assertThat(store.dropped).isEmpty();
        assertThat(repository.gcLedger()).singleElement().extracting(GcLedgerEntry::state).isEqualTo(GcState.PENDING);
        assertThat(collector.runOnce(policy).collected()).isOne();
        assertThat(store.dropped).containsExactly(candidateTable(0));
        assertThat(repository.gcLedger()).singleElement().extracting(GcLedgerEntry::state).isEqualTo(GcState.APPLIED);
    }

    @Test
    void collectsRetiredGenerationAfterRetention() {
        Generation head = published(HEAD_ID, HEAD_ATTEMPT, candidateTable(1), NOW);
        Generation retired = published(RETIRED_ID, RETIRED_ATTEMPT, candidateTable(0),
                NOW.minus(Duration.ofHours(2))).retire();
        repository.putObject(object.publish(HEAD_ID, 0, NOW));
        repository.putGeneration(head);
        repository.putGeneration(retired);

        GcReport report = collector.runOnce(new GcPolicy(RETENTION, 10));

        assertThat(report.examined()).isEqualTo(1);
        assertThat(report.collected()).isEqualTo(1);
        assertThat(report.failed()).isZero();
        assertThat(store.dropped).containsExactly(candidateTable(0));
        assertThat(repository.findGeneration(RETIRED_ID).orElseThrow().state())
                .isEqualTo(GenerationState.COLLECTED);
        assertThat(repository.findGeneration(HEAD_ID).orElseThrow().state())
                .isEqualTo(GenerationState.PUBLISHED);
        assertThat(repository.gcLedger()).hasSize(1);
        assertThat(repository.gcLedger().get(0).state())
                .isEqualTo(GcState.APPLIED);
        assertThat(repository.events())
                .extracting(event -> event.eventType())
                .contains(MaterializationEventType.GC_COLLECTED);
    }

    @Test
    void resumesTheOriginalPendingDecisionAfterCollectorRestart() {
        var retired = published(RETIRED_ID, RETIRED_ATTEMPT, candidateTable(0),
                NOW.minus(Duration.ofHours(2))).retire();
        repository.putGeneration(retired);
        String evidence = "state=RETIRED attempt=" + retired.producingAttempt().value()
                + " table=" + retired.physicalTable().qualifiedName();
        var failed = GcLedgerEntry.pending(retired.id(), evidence, NOW.minusSeconds(20));
        repository.recordGcDecision(failed);
        repository.updateGcDecision(failed.entryId(), GcState.FAILED, NOW.minusSeconds(10));
        var original = GcLedgerEntry.pending(retired.id(), evidence, NOW.minusSeconds(5));
        repository.recordGcDecision(original);

        var reopened = new GenerationGarbageCollector(repository, store, new FixedClock(NOW));
        assertThat(reopened.runOnce(new GcPolicy(RETENTION, 10)).collected()).isOne();
        assertThat(store.dropped).containsExactly(retired.physicalTable());
        assertThat(repository.gcLedger()).hasSize(2);
        assertThat(repository.gcLedger().get(0).state()).isEqualTo(GcState.FAILED);
        assertThat(repository.gcLedger().get(1)).satisfies(entry -> {
            assertThat(entry.entryId()).isEqualTo(original.entryId());
            assertThat(entry.createdAt()).isEqualTo(original.createdAt());
            assertThat(entry.state()).isEqualTo(GcState.APPLIED);
        });
    }

    @Test
    void releasingAQueryCannotCollectARetiredGenerationHeldByASameIdAttempt() {
        Generation head = published(HEAD_ID, HEAD_ATTEMPT, candidateTable(1), NOW);
        Generation retired = published(RETIRED_ID, RETIRED_ATTEMPT, candidateTable(0),
                NOW.minus(Duration.ofHours(2))).retire();
        repository.putObject(object.publish(HEAD_ID, 0, NOW));
        repository.putGeneration(head);
        repository.putGeneration(retired);
        AttemptId attempt = AttemptId.random();
        var reader = ReaderId.query(new QueryId(attempt.value().toString()));
        var refresh = ReaderId.refreshAttempt(attempt);
        repository.pinReader(new ReaderPin(RETIRED_ID, reader, "query-owner", NOW.plus(RETENTION), NOW));
        repository.pinReader(new ReaderPin(RETIRED_ID, refresh, "refresh-owner", NOW.plus(RETENTION), NOW));
        repository.releaseReaderPins(reader);

        GcReport report = collector.runOnce(new GcPolicy(RETENTION, 10));

        assertThat(report.examined()).isZero();
        assertThat(store.dropped).isEmpty();
        assertThat(repository.gcLedger()).isEmpty();
        repository.releaseReaderPins(refresh);
        assertThat(collector.runOnce(new GcPolicy(RETENTION, 10)).collected()).isOne();
        assertThat(store.dropped).containsExactly(candidateTable(0));
    }

    @Test
    void collectionRechecksReaderPinsInsertedAfterSelection() {
        Generation head = published(HEAD_ID, HEAD_ATTEMPT, candidateTable(1), NOW);
        Generation retired = published(RETIRED_ID, RETIRED_ATTEMPT, candidateTable(0),
                NOW.minus(Duration.ofHours(2))).retire();
        repository.putObject(object.publish(HEAD_ID, 0, NOW));
        repository.putGeneration(head);
        repository.putGeneration(retired);
        GcLedgerEntry entry = GcLedgerEntry.pending(RETIRED_ID, "state=RETIRED", NOW);
        repository.recordGcDecision(entry);
        // A reader pins the generation after the collector selected it and
        // before the row lock is taken.
        repository.pinReader(new ReaderPin(RETIRED_ID, ReaderId.query(new QueryId("test-reader")), "query-owner",
                NOW.plus(Duration.ofMinutes(10)), NOW));

        boolean collected = repository.collectGeneration(retired, entry,
                new MaterializationEvent("gc-race", MaterializationEventType.GC_COLLECTED,
                        object.id(), Optional.empty(), Optional.of(RETIRED_ATTEMPT),
                        Optional.of(RETIRED_ID), Optional.empty(),
                        MaterializationTestFixtures.REQUESTER,
                        MaterializationTestFixtures.REQUESTER, "collected", NOW),
                () -> store.drop(object.id(), candidateTable(0)));

        assertThat(collected).isFalse();
        assertThat(store.dropped).isEmpty();
        assertThat(repository.findGeneration(RETIRED_ID).orElseThrow().state())
                .isEqualTo(GenerationState.RETIRED);
        assertThat(repository.gcLedger()).singleElement().satisfies(ledger ->
                assertThat(ledger.state()).isEqualTo(GcState.PENDING));
    }

    @Test
    void expiredRefreshAttemptReaderStillProtectsTheRetiredGeneration() {
        Generation head = published(HEAD_ID, HEAD_ATTEMPT, candidateTable(1), NOW);
        Generation retired = published(RETIRED_ID, RETIRED_ATTEMPT, candidateTable(0),
                NOW.minus(Duration.ofHours(2))).retire();
        repository.putObject(object.publish(HEAD_ID, 0, NOW));
        repository.putGeneration(head);
        repository.putGeneration(retired);
        var refresh = ReaderId.refreshAttempt(AttemptId.random());
        var pin = new ReaderPin(RETIRED_ID, refresh, "original-refresh",
                NOW.minus(Duration.ofMinutes(1)), NOW.minus(Duration.ofMinutes(2)));
        repository.pinReader(pin);
        assertThat(collector.runOnce(new GcPolicy(RETENTION, 10)).examined()).isZero();
        assertThat(repository.findReaderPins(RETIRED_ID)).containsExactly(pin);
        assertThat(store.dropped).isEmpty();
        var entry = GcLedgerEntry.pending(RETIRED_ID, "stale selection", NOW);
        repository.recordGcDecision(entry);
        assertThat(repository.collectGeneration(retired, entry,
                new MaterializationEvent(UUID.randomUUID().toString(), MaterializationEventType.GC_COLLECTED,
                        retired.object(), Optional.empty(), Optional.empty(), Optional.of(RETIRED_ID), Optional.empty(),
                        MaterializationTestFixtures.REQUESTER, MaterializationTestFixtures.DEFINER, "gc", NOW),
                () -> { throw new AssertionError("Original refresh reader has not been released"); })).isFalse();
        assertThat(repository.findReaderPins(RETIRED_ID)).containsExactly(pin);
        assertThat(store.dropped).isEmpty();
    }

    @Test
    void collectsGenerationWhoseReaderPinExpired() {
        Generation head = published(HEAD_ID, HEAD_ATTEMPT, candidateTable(1), NOW);
        Generation retired = published(RETIRED_ID, RETIRED_ATTEMPT, candidateTable(0),
                NOW.minus(Duration.ofHours(2))).retire();
        repository.putObject(object.publish(HEAD_ID, 0, NOW));
        repository.putGeneration(head);
        repository.putGeneration(retired);
        repository.pinReader(new ReaderPin(RETIRED_ID, ReaderId.query(new QueryId("test-reader")), "query-owner",
                NOW.minus(Duration.ofMinutes(1)), NOW.minus(Duration.ofMinutes(2))));

        GcReport report = collector.runOnce(new GcPolicy(RETENTION, 10));

        assertThat(report.collected()).isEqualTo(1);
        assertThat(store.dropped).containsExactly(candidateTable(0));
        assertThat(repository.findReaderPins(RETIRED_ID)).isEmpty();
    }

    @Test
    void collectsCandidateWhoseAttemptIsTerminal() {
        PhysicalTableRef table = candidateTable(2);
        repository.putGeneration(Generation.candidate(CANDIDATE_ID, object.id(),
                MaterializationTestFixtures.INCARNATION, 1, ABANDONED_ATTEMPT, Optional.empty(),
                table, RefreshKind.FULL, VECTOR, NOW.minus(Duration.ofHours(2))));
        repository.putAttempt(attempt(ABANDONED_ATTEMPT, table)
                .markBuilding(NOW.minus(Duration.ofHours(2)))
                .abandon("owner lost", NOW.minus(Duration.ofHours(2))));

        GcReport report = collector.runOnce(new GcPolicy(RETENTION, 10));

        assertThat(report.collected()).isEqualTo(1);
        assertThat(store.dropped).containsExactly(table);
        assertThat(repository.findGeneration(CANDIDATE_ID).orElseThrow().state())
                .isEqualTo(GenerationState.COLLECTED);
    }

    @Test
    void neverCollectsQuarantinedGeneration() {
        PhysicalTableRef table = candidateTable(3);
        repository.putGeneration(Generation.candidate(QUARANTINED_ID, object.id(),
                        MaterializationTestFixtures.INCARNATION, 1, QUARANTINED_ATTEMPT,
                        Optional.empty(), table, RefreshKind.FULL, VECTOR,
                        NOW.minus(Duration.ofHours(3)))
                .quarantine());
        repository.putAttempt(attempt(QUARANTINED_ATTEMPT, table)
                .markBuilding(NOW.minus(Duration.ofHours(3)))
                .quarantine("ambiguous commit", NOW.minus(Duration.ofHours(3))));

        GcReport report = collector.runOnce(new GcPolicy(RETENTION, 10));

        assertThat(report.examined()).isZero();
        assertThat(store.dropped).isEmpty();
        assertThat(repository.findGeneration(QUARANTINED_ID).orElseThrow().state())
                .isEqualTo(GenerationState.QUARANTINED);
    }

    @Test
    void collectsQuarantinedGenerationWhenAttemptIsAbandoned() {
        PhysicalTableRef table = candidateTable(6);
        repository.putGeneration(Generation.candidate(QUARANTINED_ID, object.id(),
                        MaterializationTestFixtures.INCARNATION, 1, ABANDONED_ATTEMPT,
                        Optional.empty(), table, RefreshKind.FULL, VECTOR,
                        NOW.minus(Duration.ofHours(3)))
                .quarantine());
        repository.putAttempt(attempt(ABANDONED_ATTEMPT, table)
                .markBuilding(NOW.minus(Duration.ofHours(3)))
                .abandon("owner lost", NOW.minus(Duration.ofHours(3))));

        GcReport report = collector.runOnce(new GcPolicy(RETENTION, 10));

        assertThat(report.collected()).isEqualTo(1);
        assertThat(store.dropped).containsExactly(table);
        assertThat(repository.findGeneration(QUARANTINED_ID).orElseThrow().state())
                .isEqualTo(GenerationState.COLLECTED);
    }

    @Test
    void retainsGenerationAndMarksLedgerFailedWhenDropFails() {
        Generation head = published(HEAD_ID, HEAD_ATTEMPT, candidateTable(1), NOW);
        Generation retired = published(RETIRED_ID, RETIRED_ATTEMPT, candidateTable(0),
                NOW.minus(Duration.ofHours(2))).retire();
        repository.putObject(object.publish(HEAD_ID, 0, NOW));
        repository.putGeneration(head);
        repository.putGeneration(retired);
        store.failures.add(candidateTable(0));

        GcReport report = collector.runOnce(new GcPolicy(RETENTION, 10));

        assertThat(report.examined()).isEqualTo(1);
        assertThat(report.collected()).isZero();
        assertThat(report.failed()).isEqualTo(1);
        assertThat(repository.findGeneration(RETIRED_ID).orElseThrow().state())
                .isEqualTo(GenerationState.RETIRED);
        assertThat(repository.gcLedger()).hasSize(1);
        assertThat(repository.gcLedger().get(0).state())
                .isEqualTo(GcState.FAILED);
    }

    @Test
    void failedPhysicalDropCannotBlockLaterGenerationsAndRetriesNextSweep() {
        Instant settled = NOW.minus(Duration.ofHours(2));
        var first = eligibleCandidate(1, settled);
        var second = eligibleCandidate(2, settled);
        repository.putGeneration(first);
        repository.putGeneration(second);
        store.failures.add(first.physicalTable());
        var policy = new GcPolicy(RETENTION, 1);

        var failed = collector.runOnce(policy);
        assertThat(failed.failed()).isOne();
        assertThat(failed.scannedGenerationRows()).isOne();
        assertThat(failed.sweepExhausted()).isFalse();
        var next = new GenerationGarbageCollector(repository, store, new FixedClock(NOW)).runOnce(policy);
        assertThat(next.collected()).isOne();
        assertThat(next.sweepExhausted()).isTrue();
        assertThat(store.dropped).containsExactly(second.physicalTable());

        store.failures.clear();
        assertThat(collector.runOnce(policy).collected()).isOne();
        assertThat(store.dropped).containsExactly(second.physicalTable(), first.physicalTable());
    }

    @Test
    void boundsMetadataPagesEvenWithNoEligibleRowsAndResumesAfterProtection() {
        Instant settled = NOW.minus(Duration.ofHours(2));
        for (int i = 1; i <= 17; i++) {
            var generation = eligibleCandidate(i, settled);
            repository.putGeneration(generation);
            repository.pinReader(new ReaderPin(generation.id(), ReaderId.refreshAttempt(AttemptId.random()),
                    "refresh", NOW.minusSeconds(1), NOW.minusSeconds(2)));
        }
        var last = eligibleCandidate(18, settled);
        repository.putGeneration(last);
        var policy = new GcPolicy(RETENTION, 1);
        var first = collector.runOnce(policy);
        assertThat(first.scanPages()).isEqualTo(16);
        assertThat(first.scannedGenerationRows()).isEqualTo(16);
        assertThat(first.examined()).isZero();
        assertThat(first.sweepExhausted()).isFalse();
        var next = collector.runOnce(policy);
        assertThat(next.scannedGenerationRows()).isEqualTo(2);
        assertThat(next.collected()).isOne();
        assertThat(next.sweepExhausted()).isTrue();
        assertThat(store.dropped).containsExactly(last.physicalTable());
    }

    private Generation eligibleCandidate(int number, Instant settled) {
        String suffix = String.format("%02x", number);
        var id = generationId(suffix);
        var producing = attemptId(suffix);
        var table = candidateTable(number);
        repository.putAttempt(attempt(producing, table).markBuilding(settled).abandon("owner lost", settled));
        return Generation.candidate(id, object.id(), MaterializationTestFixtures.INCARNATION, 1, producing,
                Optional.empty(), table, RefreshKind.FULL, VECTOR, settled);
    }

    @Test
    void retainsBaseGenerationReferencedByALiveGeneration() {
        PhysicalTableRef baseTable = candidateTable(4);
        PhysicalTableRef dependentTable = candidateTable(5);
        repository.putGeneration(Generation.candidate(BASE_ID, object.id(),
                MaterializationTestFixtures.INCARNATION, 1, ABANDONED_ATTEMPT, Optional.empty(),
                baseTable, RefreshKind.FULL, VECTOR, NOW.minus(Duration.ofHours(3))));
        repository.putAttempt(attempt(ABANDONED_ATTEMPT, baseTable)
                .markBuilding(NOW.minus(Duration.ofHours(3)))
                .abandon("owner lost", NOW.minus(Duration.ofHours(3))));
        repository.putGeneration(Generation.candidate(DEPENDENT_ID, object.id(),
                MaterializationTestFixtures.INCARNATION, 2, BUILDING_ATTEMPT,
                Optional.of(BASE_ID), dependentTable, RefreshKind.INCREMENTAL_APPEND_ONLY,
                VECTOR, NOW.minus(Duration.ofHours(2))));
        repository.putAttempt(attempt(BUILDING_ATTEMPT, dependentTable)
                .markBuilding(NOW.minus(Duration.ofHours(2))));

        GcReport report = collector.runOnce(new GcPolicy(RETENTION, 10));

        assertThat(report.examined()).isZero();
        assertThat(store.dropped).isEmpty();
        assertThat(repository.findGeneration(BASE_ID).orElseThrow().state())
                .isEqualTo(GenerationState.CANDIDATE);
    }

    private Generation published(GenerationId id, AttemptId attemptId, PhysicalTableRef table,
            Instant at) {
        return Generation.candidate(id, object.id(), MaterializationTestFixtures.INCARNATION, 1,
                        attemptId, Optional.empty(), table, RefreshKind.FULL, VECTOR, at)
                .commit(MaterializationTestFixtures.evidence("commit-" + id.value()), at)
                .publish(at);
    }

    private RefreshAttempt attempt(AttemptId attemptId, PhysicalTableRef table) {
        return RefreshAttempt.reserve(attemptId, new CommandId("attempt-" + attemptId.value()), object,
                MaterializationTestFixtures.definition(object.id(), VECTOR),
                MaterializationTestFixtures.REQUESTER,
                new RefreshAttempt.AttemptScope(Optional.empty(), RefreshKind.FULL, VECTOR,
                        TriggerKind.MANUAL, MaterializationTestFixtures.fence(), table),
                NOW.minus(Duration.ofHours(3)));
    }

    private static PhysicalTableRef candidateTable(int discriminator) {
        return MaterializationTestFixtures.candidate(discriminator);
    }

    private static GenerationId generationId(String suffix) {
        return new GenerationId(UUID.fromString(
                "00000000-0000-0000-0000-0000000000" + suffix));
    }

    private static AttemptId attemptId(String suffix) {
        return new AttemptId(UUID.fromString(
                "00000000-0000-0000-0000-0000000000" + suffix));
    }

    private static final class RecordingStore implements PhysicalGenerationStore {

        private final List<PhysicalTableRef> dropped = new ArrayList<>();
        private final Set<PhysicalTableRef> failures = new HashSet<>();

        @Override
        public boolean exists(org.pangrova.materialization.api.domain.MaterializationId object,
                PhysicalTableRef table) {
            return !dropped.contains(table);
        }

        @Override
        public void drop(org.pangrova.materialization.api.domain.MaterializationId object,
                PhysicalTableRef table) {
            if (failures.contains(table)) {
                throw new IllegalStateException("drop failed for " + table.qualifiedName());
            }
            dropped.add(table);
        }
    }

    private record FixedClock(Instant now) implements Clock {
    }
}
