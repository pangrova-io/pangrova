package org.pangrova.coordinator.materialization;

import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldOutcome;
import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldState;
import org.apache.iceberg.catalog.TableIdentifier;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.iceberg.IcebergMaterializationSourceProvider;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.GcLedgerEntry;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.Owner;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Base;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Scope;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.api.enums.GcState;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.enums.ReaderKind;
import org.pangrova.materialization.api.port.MaterializationEvent;
import org.pangrova.materialization.usecase.SourcePinSweeper;
import org.pangrova.materialization.usecase.GenerationGarbageCollector;
import org.pangrova.materialization.usecase.GcPolicy;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadHolds;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual SDK + PostgreSQL pin acquisitions and ordinary old cleanup; no simulated Native completion. */
final class MaterializationRetainedReadHoldFixture {
    private MaterializationRetainedReadHoldFixture() {}

    static void exercise(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            AffectedKeyInsertReadFenceIntegrationTest.Reserved next, Generation published,
            IcebergMaterializationSourceProvider provider, PinnedSource target, PinnedSource before,
            PinnedSource base) throws Exception {
        var anchor = next.anchor();
        var scope = new Scope(next.attempt().id(),
                new Owner(anchor.executionId(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken()),
                next.attempt().fence().controlEpoch(), next.attempt().refreshKind(),
                java.util.Optional.of(new Base(published.id(), published.producingAttempt())), target.tenant());
        var store = new JdbcMaterializationRetainedReadHolds(fixture.db());
        var edge = new CoordinatorRetainedReadHolds(fixture.registry(), store);
        var reservation = new MaterializationRetainedReadHolds(scope, List.of(
                edge.capture(scope, RetainedReadRole.TARGET, target.source(), target.snapshot(),
                        provider.resolveExactSnapshot(target)),
                edge.capture(scope, RetainedReadRole.BEFORE, before.source(), before.snapshot(),
                        provider.resolveExactSnapshot(before)),
                edge.capture(scope, RetainedReadRole.BASE_PHYSICAL, base.source(), base.snapshot(),
                        provider.resolveExactSnapshot(base))));
        verifyNewerBaseCannotReplacePublication(fixture, published, provider, edge, store, reservation);
        reserveConcurrently(fixture, store, reservation);
        assertThat(store.find(scope.attempt()).orElseThrow().reservation()).isEqualTo(reservation);
        assertThat(store.find(scope.attempt()).orElseThrow().states().values())
                .containsOnly(RetainedReadHoldState.RESERVED);
        assertThat(reservation.selection(RetainedReadRole.TARGET).selectedSnapshot()).isNotEqualTo(reservation.selection(RetainedReadRole.BEFORE).selectedSnapshot());

        // The original owner lost its response after the real SDK persisted the tag.
        // A new store instance still sees uncertainty, not HELD, and retries the same owner.
        assertThat(store.begin(scope, RetainedReadRole.TARGET)).isEqualTo(RetainedReadHoldState.ACQUIRING);
        var prior = provider.pin(target.source(), scope.tenant(), target.snapshot(), scope.pinOwner(RetainedReadRole.TARGET));
        var recoveredStore = new JdbcMaterializationRetainedReadHolds(fixture.db());
        assertThat(recoveredStore.find(scope.attempt()).orElseThrow().states().get(RetainedReadRole.TARGET))
                .isEqualTo(RetainedReadHoldState.ACQUIRING);
        var recovered = new CoordinatorRetainedReadHolds(fixture.registry(), recoveredStore);
        assertThat(recovered.acquire(scope, RetainedReadRole.TARGET).pin()).isEqualTo(prior);
        assertThat(recovered.acquire(scope, RetainedReadRole.TARGET).pin()).isEqualTo(prior);
        var retainedBefore = recovered.acquire(scope, RetainedReadRole.BEFORE);
        var retainedBase = recovered.acquire(scope, RetainedReadRole.BASE_PHYSICAL);
        assertThat(retainedBase.selectedSnapshot()).isEqualTo(reservation.selection(RetainedReadRole.BASE_PHYSICAL).selectedSnapshot());
        assertThat(fixture.sdk().loadTable(TableIdentifier.of(base.source().schema(), base.source().table()))
                .currentSnapshot().snapshotId()).isNotEqualTo(retainedBase.selectedSnapshot());
        assertThat(recoveredStore.find(scope.attempt()).orElseThrow().states().values())
                .containsOnly(RetainedReadHoldState.HELD);
        assertThat(retainedBefore.pin().pinOwner()).isNotEqualTo(prior.pinOwner());

        // A timeout does not authorize ordinary source release. The original role
        // owners and the original physical base must also survive expiry.
        var repository = new JdbcMaterializationRepository(fixture.db());
        assertThat(new JdbcExecutionAnchorStore(fixture.db()).yield(anchor)).isTrue();
        assertThatThrownBy(() -> recovered.acquire(scope, RetainedReadRole.TARGET)).hasMessageContaining("begin retained read");
        assertThat(recoveredStore.find(scope.attempt()).orElseThrow().states().values())
                .containsOnly(RetainedReadHoldState.HELD);
        dropLogicalObject(repository, published);
        Instant now = Instant.now().plus(Duration.ofDays(1));
        var sweeper = new SourcePinSweeper(repository, new CoordinatorSourceSnapshotPinner(fixture.registry()), () -> now);
        var report = sweeper.sweep(Duration.ZERO, 20);
        assertThat(report.failed()).isZero();
        assertThat(report.released()).isZero();
        assertThat(provider.resolveExactSnapshot(target).snapshotId()).isPresent();
        // These three ordinary holds were acquired only by this isolated fixture.
        provider.unpin(target);
        provider.unpin(before);
        provider.unpin(base);
        verifyLegacyReaderAndGc(fixture, repository, published, next, now);

        for (var role : RetainedReadRole.values()) {
            var selected = reservation.selection(role);
            var actual = provider.resolveExactSnapshot(selected.expectedPin(scope));
            assertThat(actual.snapshotId().orElseThrow()).isEqualTo(selected.selectedSnapshot());
            assertThat(actual.sourceIdentity()).isEqualTo(selected.sourceIdentity());
        }
        assertThat(recoveredStore.find(scope.attempt()).orElseThrow().states().values())
                .containsOnly(RetainedReadHoldState.HELD);
    }

    private static void verifyNewerBaseCannotReplacePublication(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            Generation published, IcebergMaterializationSourceProvider provider, CoordinatorRetainedReadHolds edge,
            JdbcMaterializationRetainedReadHolds store, MaterializationRetainedReadHolds original) throws Exception {
        var source = original.selection(RetainedReadRole.BASE_PHYSICAL).source();
        var table = fixture.sdk().loadTable(TableIdentifier.of(source.schema(), source.table()));
        table.newAppend().appendFile(AffectedKeyInsertReadFenceIntegrationTest.aggregateFile(table, "later", 1, 99)).commit();
        var latest = fixture.selected(source.schema(), source.table());
        var latestToken = provider.describeExactSelected(source, original.scope().tenant(), latest,
                original.selection(RetainedReadRole.BASE_PHYSICAL).snapshot().policyFingerprint());
        var latestBase = edge.capture(original.scope(), RetainedReadRole.BASE_PHYSICAL, source, latestToken, latest);
        assertThat(latestBase.selectedSnapshot()).isNotEqualTo(original.selection(RetainedReadRole.BASE_PHYSICAL).selectedSnapshot());
        var newer = new MaterializationRetainedReadHolds(original.scope(), List.of(
                original.selection(RetainedReadRole.TARGET), original.selection(RetainedReadRole.BEFORE), latestBase));
        assertThatThrownBy(() -> edge.reserve(newer)).hasMessageContaining("reserve retained read holds");
        assertThat(store.find(original.scope().attempt())).isEmpty();
        var reader = new JdbcMaterializationRepository(fixture.db()).findReaderPins(published.id());
        assertThat(reader).singleElement().satisfies(pin -> assertThat(pin.expiresAt())
                .isBefore(Instant.now().plus(Duration.ofDays(1))));
    }

    private static void reserveConcurrently(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            JdbcMaterializationRetainedReadHolds store, MaterializationRetainedReadHolds reservation) throws Exception {
        var concurrent = Executors.newFixedThreadPool(2);
        try {
            var first = concurrent.submit(() -> store.reserve(reservation));
            var second = concurrent.submit(() -> new JdbcMaterializationRetainedReadHolds(fixture.db()).reserve(reservation));
            assertThat(java.util.List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(RetainedReadHoldOutcome.RESERVED,
                            RetainedReadHoldOutcome.REPLAYED);
        } finally {
            concurrent.shutdownNow();
        }
    }

    private static void dropLogicalObject(JdbcMaterializationRepository repository, Generation published) {
        var header = repository.findObject(published.object()).orElseThrow();
        var dropping = header.transitionTo(ObjectState.DROPPING, header.revision(), Instant.now());
        repository.updateObject(dropping, header.revision(), CommandId.random(),
                event(published, MaterializationEventType.OBJECT_DROPPED));
        var dropped = dropping.dropped(dropping.revision(), Instant.now());
        repository.dropObject(dropped, Optional.of(published.id()), dropping.revision(), CommandId.random(),
                event(published, MaterializationEventType.OBJECT_DROPPED));
        assertThat(repository.findGeneration(published.id()).orElseThrow().state()).isEqualTo(GenerationState.RETIRED);
    }

    private static void verifyLegacyReaderAndGc(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            JdbcMaterializationRepository repository, Generation published,
            AffectedKeyInsertReadFenceIntegrationTest.Reserved next, Instant now) {
        var reader = ReaderId.refreshAttempt(next.attempt().id());
        repository.releaseReaderPin(published.id(), reader);
        repository.releaseReaderPins(reader);
        var unrelated = new ReaderId(ReaderKind.QUERY, "ordinary-reader");
        repository.pinReader(new ReaderPin(published.id(), unrelated, "ordinary-test", now.minusSeconds(60),
                now.minusSeconds(120)));
        repository.purgeExpiredReaderPins(now, 1024);
        assertThat(repository.findReaderPins(published.id())).singleElement().satisfies(pin -> {
            assertThat(pin.reader()).isEqualTo(reader);
            assertThat(pin.expiresAt()).isAfter(now);
        });

        // Actually collect the abandoned candidate so it no longer has a generation
        // dependency on the retired base. The old reader fence must stand on its own.
        var candidate = repository.findGeneration(next.generation().id()).orElseThrow();
        String evidence = "state=" + candidate.state().name() + " attempt=" + candidate.producingAttempt().value()
                + " table=" + candidate.physicalTable().qualifiedName();
        var original = GcLedgerEntry.pending(candidate.id(), evidence, now.minusSeconds(1));
        repository.recordGcDecision(original);
        var recovered = new JdbcMaterializationRepository(fixture.db());
        var commits = new org.pangrova.persistence.materialization.postgresql.JdbcNativeMaterializationCommits(
                fixture.db());
        var physical = new CoordinatorPhysicalGenerationStore(fixture.registry(),
                new OtelExecutionTraceContextFactory(), commits);
        var table = candidate.physicalTable();
        var registration = fixture.registry().tableControl().find(table.catalog(), table.schema(), table.table())
                .orElseThrow();
        assertThat(commits.generationOutput(candidate)).isEmpty();
        assertThat(commits.unusedCandidate(candidate, registration.createdAt(), registration.ownerPrincipal()))
                .isTrue();
        assertThat(commits.unusedCandidate(candidate, Instant.EPOCH, registration.ownerPrincipal())).isFalse();
        assertThat(commits.unusedCandidate(candidate, registration.createdAt(), "other-creator")).isFalse();
        assertThat(physical.exists(candidate.object(), candidate.physicalTable())).isTrue();
        var report = new GenerationGarbageCollector(recovered, physical, () -> now)
                .runOnce(new GcPolicy(Duration.ZERO, 64));
        assertThat(report.collected()).isOne();
        assertThat(fixture.registry().tableControl().find(table.catalog(), table.schema(), table.table())).isEmpty();
        assertThat(fixture.sdk().tableExists(TableIdentifier.of(candidate.physicalTable().schema(),
                candidate.physicalTable().table()))).isFalse();
        assertThat(recovered.findGcHistory(candidate.object().tenant(), Optional.of(candidate.object()), 64))
                .filteredOn(entry -> entry.generation().equals(candidate.id())).singleElement().satisfies(entry -> {
                    assertThat(entry.entryId()).isEqualTo(original.entryId());
                    assertThat(entry.evidence()).isEqualTo(evidence);
                    assertThat(entry.state()).isEqualTo(GcState.APPLIED);
                });
        assertThat(repository.findCollectableGenerations(now, now, 64)).extracting(Generation::id)
                .doesNotContain(published.id());
        var retired = repository.findGeneration(published.id()).orElseThrow();
        var decision = GcLedgerEntry.pending(retired.id(), "ordinary retired generation", now);
        repository.recordGcDecision(decision);
        assertThat(repository.collectGeneration(retired, decision,
                event(retired, MaterializationEventType.GC_COLLECTED, now),
                () -> { throw new AssertionError("Retained physical base must not be dropped"); })).isFalse();
        assertThat(fixture.sdk().tableExists(TableIdentifier.of(published.physicalTable().schema(),
                published.physicalTable().table()))).isTrue();
    }

    private static MaterializationEvent event(Generation generation, MaterializationEventType event) {
        return event(generation, event, Instant.now());
    }

    private static MaterializationEvent event(Generation generation, MaterializationEventType event, Instant now) {
        Principal actor = new Principal("fence-owner");
        return new MaterializationEvent(UUID.randomUUID().toString(), event, generation.object(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.empty(), actor, actor, "", now);
    }
}
