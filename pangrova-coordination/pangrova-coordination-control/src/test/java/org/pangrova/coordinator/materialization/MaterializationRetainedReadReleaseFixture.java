package org.pangrova.coordinator.materialization;

import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldState;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.catalog.TableIdentifier;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.RetainedReadRelease;
import org.pangrova.connector.iceberg.IcebergMaterializationSourceProvider;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadHoldStore;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadReleaseStore.Intent;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadHolds;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadReleases;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual original SDK holds, positive V204 retirement and PostgreSQL release/reader transactions. */
final class MaterializationRetainedReadReleaseFixture {
    private MaterializationRetainedReadReleaseFixture() {}

    static void requireNotReady(DataSource db, AttemptId attempt, boolean settled) {
        assertThatThrownBy(() -> new JdbcMaterializationRetainedReadReleases(db).begin(attempt, RetainedReadRole.TARGET))
                .hasMessageContaining("begin retained read release").rootCause().hasMessageContaining(settled
                        ? "exact positive retirement" : "settled original attempt");
    }

    static void settleBeforeDrain(MaterializationRuntimeQualification mode, JdbcMaterializationRepository repository,
            AffectedKeyInsertReadFenceIntegrationTest.Reserved next, Generation published) {
        if (mode == MaterializationRuntimeQualification.RELEASE_ZERO) settle(repository, next, published);
    }

    private static void settle(JdbcMaterializationRepository repository,
            AffectedKeyInsertReadFenceIntegrationTest.Reserved next, Generation published) {
        repository.settleAttempt(next.attempt(), next.attempt().fail("cancelled", Instant.now()), next.generation(),
                AffectedKeyInsertReadFenceIntegrationTest.event(MaterializationEventType.ATTEMPT_FAILED, published.object()));
    }

    static void exerciseIfEnabled(MaterializationRuntimeQualification mode,
            AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            AffectedKeyInsertReadFenceIntegrationTest.Reserved next, Generation published,
            IcebergMaterializationSourceProvider provider, JdbcMaterializationRepository repository,
            PinnedSource before, PinnedSource target, PinnedSource base) throws Exception {
        if (!mode.releaseRuntime()) return;
        var db = fixture.db();
        var originalGeneration = repository.findGeneration(published.id()).orElseThrow();
        var attempt = next.attempt().id();
        var originalAttempt = repository.findAttempt(attempt).orElseThrow();
        var quarantined = mode == MaterializationRuntimeQualification.ALLOCATION_AFFECTED_QUARANTINED_LOCAL
                ? Optional.of(captureQuarantinedCandidate(fixture, repository, originalAttempt, published))
                : Optional.<QuarantinedCandidate>empty();
        if (quarantined.isEmpty() && !originalAttempt.state().isTerminal()) {
            requireNotReady(db, attempt, false);
            settle(repository, next, published);
        }
        var store = new JdbcMaterializationRetainedReadReleases(db);
        var holds = new JdbcMaterializationRetainedReadHolds(db).find(attempt).orElseThrow();
        var recovered = new CoordinatorRetainedReadRelease(fixture.registry(), new JdbcMaterializationRetainedReadReleases(db));
        assertProtected(db, attempt, published, true);
        repository.releaseReaderPin(published.id(), ReaderId.refreshAttempt(attempt)); // previous-version cleanup path
        assertProtected(db, attempt, published, true);

        var first = concurrentBegin(db, attempt);
        var request = first.request();
        assertThat(first.confirmed()).isFalse();
        var table = fixture.sdk().loadTable(TableIdentifier.of(before.source().schema(), before.source().table()));
        String tag = tag(request);
        assertThat(table.refs().get(tag).snapshotId()).isEqualTo(request.selectedSnapshot());
        var differentTable = new RetainedReadRelease.Request(request.intentId(), request.pin(),
                request.selectedSnapshot(), request.sourceIdentity(), UUID.randomUUID(), request.tableLocation());
        assertThatThrownBy(() -> provider.releaseRetainedRead(differentTable)).hasMessageContaining("identity");
        // A normal ref change in this isolated fixture is not proof of the held snapshot.
        long other = table.currentSnapshot().snapshotId();
        table.manageSnapshots().replaceTag(tag, other).commit();
        table.refresh();
        assertThatThrownBy(() -> provider.releaseRetainedRead(request)).hasMessageContaining("original held snapshot");
        assertThat(table.refs().get(tag).snapshotId()).isEqualTo(other);
        table.manageSnapshots().replaceTag(tag, request.selectedSnapshot()).commit();
        table.refresh();

        // Actual SDK mutation; intentionally lose the acknowledgement before
        // the database confirm to model process exit at this precise boundary.
        var lost = provider.releaseRetainedRead(request);
        assertThat(lost.matches(request)).isTrue();
        table.refresh();
        assertThat(table.refs()).doesNotContainKey(tag);
        assertThat(store.begin(attempt, RetainedReadRole.BEFORE)).isEqualTo(first);
        assertProtected(db, attempt, published, true);
        assertThat(provider.resolveExactSnapshot(before).snapshotId()).isPresent();
        var replayed = recovered.release(attempt, RetainedReadRole.BEFORE);
        assertThat(replayed.confirmed()).isTrue();
        assertThat(replayed.id()).isEqualTo(first.id());
        assertThat(recovered.release(attempt, RetainedReadRole.BEFORE)).isEqualTo(replayed);
        assertProtected(db, attempt, published, true);

        // Confirm only an actual receipt on its own original intent.
        var targetIntent = store.begin(attempt, RetainedReadRole.TARGET);
        assertThatThrownBy(() -> store.confirm(targetIntent, lost, targetIntent.selection().identity().catalogSha256()))
                .hasMessageContaining("Conflicting retained read release");
        assertThat(store.begin(attempt, RetainedReadRole.TARGET).confirmed()).isFalse();

        var pool = Executors.newFixedThreadPool(2);
        try {
            var targetRelease = pool.submit(() -> recovered.release(attempt, RetainedReadRole.TARGET));
            var baseRelease = pool.submit(() -> new CoordinatorRetainedReadRelease(fixture.registry(),
                    new JdbcMaterializationRetainedReadReleases(db)).release(attempt, RetainedReadRole.BASE_PHYSICAL));
            assertThat(List.of(targetRelease.get(30, TimeUnit.SECONDS), baseRelease.get(30, TimeUnit.SECONDS)))
                    .allMatch(Intent::confirmed);
        } finally {
            pool.shutdownNow();
        }
        assertProtected(db, attempt, published, false);
        assertThatThrownBy(() -> repository.pinReader(new ReaderPin(published.id(), ReaderId.refreshAttempt(attempt),
                "materialization-attempt:" + attempt.value(), Instant.now().plusSeconds(60), Instant.now())))
                .rootCause().hasMessageContaining("released retained base reader cannot be reacquired");
        assertProtected(db, attempt, published, false);
        var finalHolds = new JdbcMaterializationRetainedReadHolds(db).find(attempt).orElseThrow();
        assertThat(finalHolds).isEqualTo(holds);
        assertThat(finalHolds.states().values()).containsOnly(RetainedReadHoldState.HELD);
        for (var role : RetainedReadRole.values()) {
            var released = store.begin(attempt, role);
            assertThat(released.confirmed()).isTrue();
            var physical = fixture.sdk().loadTable(TableIdentifier.of(released.selection().source().schema(),
                    released.selection().source().table()));
            assertThat(physical.refs()).doesNotContainKey(tag(released.request()));
            assertThat(recovered.release(attempt, role)).isEqualTo(released);
        }
        // Legacy independent holds are never removed by the new release lifecycle.
        assertThat(provider.resolveExactSnapshot(before).snapshotId()).isPresent();
        assertThat(provider.resolveExactSnapshot(target).snapshotId()).isPresent();
        assertThat(provider.resolveExactSnapshot(base).snapshotId()).isPresent();
        assertThat(repository.findGeneration(published.id()).orElseThrow()).isEqualTo(originalGeneration);
        quarantined.ifPresent(candidate -> requireQuarantinedCandidateUnchanged(fixture, repository, candidate));
    }

    private record QuarantinedCandidate(RefreshAttempt attempt, Generation generation,
            String uuid, String location, String metadataLocation) {}

    private static QuarantinedCandidate captureQuarantinedCandidate(
            AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, JdbcMaterializationRepository repository,
            RefreshAttempt attempt, Generation published) {
        var generation = repository.findGenerationByAttempt(attempt.id()).orElseThrow();
        assertThat(attempt.state()).isEqualTo(AttemptState.QUARANTINED);
        assertThat(generation.state()).isEqualTo(GenerationState.QUARANTINED);
        assertThat(generation.baseGeneration()).contains(published.id());
        var physical = generation.physicalTable();
        var table = fixture.sdk().loadTable(TableIdentifier.of(physical.schema(), physical.table()));
        var metadata = ((HasTableOperations) table).operations().refresh();
        return new QuarantinedCandidate(attempt, generation, metadata.uuid(), metadata.location(),
                metadata.metadataFileLocation());
    }

    private static void requireQuarantinedCandidateUnchanged(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            JdbcMaterializationRepository repository, QuarantinedCandidate original) {
        assertThat(repository.findAttempt(original.attempt().id())).contains(original.attempt());
        assertThat(repository.findGenerationByAttempt(original.attempt().id())).contains(original.generation());
        var physical = original.generation().physicalTable();
        var table = fixture.sdk().loadTable(TableIdentifier.of(physical.schema(), physical.table()));
        var metadata = ((HasTableOperations) table).operations().refresh();
        assertThat(metadata.uuid()).isEqualTo(original.uuid());
        assertThat(metadata.location()).isEqualTo(original.location());
        assertThat(metadata.metadataFileLocation()).isEqualTo(original.metadataLocation());
        var horizon = Instant.now().plusSeconds(86400);
        assertThat(repository.findCollectableGenerations(horizon, horizon, 100))
                .noneMatch(eligible -> eligible.id().equals(original.generation().id()));
    }

    private static Intent concurrentBegin(DataSource db, AttemptId attempt) throws Exception {
        var pool = Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> new JdbcMaterializationRetainedReadReleases(db).begin(attempt, RetainedReadRole.BEFORE));
            var second = pool.submit(() -> new JdbcMaterializationRetainedReadReleases(db).begin(attempt, RetainedReadRole.BEFORE));
            var original = first.get(30, TimeUnit.SECONDS);
            assertThat(second.get(30, TimeUnit.SECONDS)).isEqualTo(original);
            return original;
        } finally {
            pool.shutdownNow();
        }
    }

    private static String tag(RetainedReadRelease.Request request) {
        return "pangrova_materialization_" + Sha256Digests.sha256Hex(request.pin().pinOwner()).substring(0, 32)
                + '_' + request.selectedSnapshot();
    }

    private static void assertProtected(DataSource db, AttemptId attempt, Generation base, boolean retained)
            throws SQLException {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT
                    (SELECT count(*) FROM materialization.reader_pins p
                     WHERE p.generation_id=? AND p.reader_kind='REFRESH_ATTEMPT' AND p.reader_id=?
                       AND p.expires_at='infinity'::timestamptz),
                    (SELECT count(*) FROM materialization.retained_read_holds h
                     WHERE h.base_generation_id=? AND h.role='BASE_PHYSICAL'),
                    (SELECT count(*) FROM materialization.retained_read_holds h
                     WHERE h.base_generation_id=? AND h.role='BASE_PHYSICAL'
                       AND NOT EXISTS (SELECT 1 FROM materialization.retained_read_release_completions c
                                       WHERE c.attempt_id=h.attempt_id)),
                    (SELECT count(*) FROM materialization.retained_read_release_completions c WHERE c.attempt_id=?)
                """)) {
            query.setObject(1, base.id().value());
            query.setString(2, attempt.value().toString());
            query.setObject(3, base.id().value());
            query.setObject(4, base.id().value());
            query.setObject(5, attempt.value());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong(1)).isEqualTo(retained ? 1 : 0);
                assertThat(row.getLong(2)).isEqualTo(1); // old collector over-retains immutable V203 row
                assertThat(row.getLong(3)).isEqualTo(retained ? 1 : 0); // new exact release guard
                assertThat(row.getLong(4)).isEqualTo(retained ? 0 : 1);
            }
        }
    }
}
