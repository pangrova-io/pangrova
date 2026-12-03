package org.pangrova.coordinator.materialization;

import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldState;
import org.pangrova.execution.api.stage.MaterializationReadScope;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.connector.iceberg.IcebergMaterializationSourceProvider;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Selection;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.domain.PartitionAlignment;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.refresh.RefreshContext;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.strategy.FullRefreshStrategyFactory;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadHoldStore;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationPlanAdmissions;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadHolds;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadReleases;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.SOURCE;

/** Genuine SDK original hold, protected planning, positive journal retirement and exact CAS release. */
final class FullRetainedReadFixture {
    private FullRetainedReadFixture() {}

    record Context(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            JdbcMaterializationRepository repository, IcebergMaterializationSourceProvider provider,
            JdbcMaterializationPlanAdmissions admissions, MaterializationObject header,
            DefinitionRevision definition, PhysicalTableRef candidate) {}

    static void exercise(Context context, long epoch, CommandId command, SourceSnapshotRef observed,
            Table sourceTable, DataFile originalFile, DynamicRbacAccessControl access,
            MaterializationRuntimeQualification mode) throws Exception {
        var fixture = context.fixture();
        var repository = context.repository();
        var provider = context.provider();
        var admissions = context.admissions();
        var header = context.header();
        var definition = context.definition();
        var candidate = context.candidate();
        var db = fixture.db();
        var id = AttemptId.random();
        try (var drain = MaterializationRetainedExecutionDrainFixture.open(db, mode)) {
            var full = AffectedKeyInsertReadFenceIntegrationTest.reserve(repository, fixture, header, definition,
                    new AffectedKeyInsertReadFenceIntegrationTest.ReservationInput(
                            id, observed, org.pangrova.materialization.api.enums.RefreshKind.FULL,
                            Optional.empty(), candidate),
                    new AffectedKeyInsertReadFenceIntegrationTest.ReservationFence(epoch, drain.incarnation(),
                            Optional.empty(), command), List.of());
            var pin = drain.acquireFull(fixture, full, provider, SOURCE, observed, fixture.selected("raw", "events"));
            var hold = new JdbcMaterializationRetainedReadHolds(db).find(id).orElseThrow();
            assertThat(hold.states()).containsExactlyEntriesOf(Map.of(RetainedReadRole.TARGET,
                    mode == MaterializationRuntimeQualification.ALLOCATION_UNKNOWN
                            ? RetainedReadHoldState.ACQUIRING
                            : RetainedReadHoldState.HELD));
            assertThat(hold.reservation().scope().base()).isEmpty();
            var original = hold.reservation().selection(RetainedReadRole.TARGET);
            requireCanonicalScope(db, original);
            long snapshot = original.selectedSnapshot();
            sourceTable.refresh();
            String originalTag = tag(pin.pinOwner(), snapshot);
            assertThat(sourceTable.refs()).containsKey(originalTag).doesNotContainKey(tag(id.value().toString(), snapshot));
            assertThat(count(db, id, "SELECT count(*) FROM materialization.source_pins WHERE attempt_id=?")).isZero();

            if (mode == MaterializationRuntimeQualification.ALLOCATION_UNKNOWN) {
                repository.settleAttempt(full.attempt(), full.attempt().fail("acquisition-unknown", Instant.now()),
                        full.generation(), AffectedKeyInsertReadFenceIntegrationTest.event(
                                MaterializationEventType.ATTEMPT_FAILED, header.id()));
                drain.finishUnknownAllocation();
                org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> new JdbcMaterializationRetainedReadReleases(db).begin(id, RetainedReadRole.TARGET))
                        .hasMessageContaining("begin retained read release");
                sourceTable.refresh();
                assertThat(sourceTable.refs()).containsKey(originalTag);
                assertThat(new JdbcMaterializationRetainedReadHolds(db).find(id).orElseThrow()).isEqualTo(hold);
                return;
            }
            var plan = new FullRefreshStrategyFactory().create().plan(new RefreshContext(definition, Optional.empty(),
                    full.attempt().sourceVector(), candidate, Map.of(), Optional.empty(), PartitionAlignment.NONE));
            var input = new RetainedMaterializationSchedulerFixture.Input(
                    fixture, full, definition, plan, provider, pin, admissions);
            if (mode.allocationOnly()) {
                var failure = RetainedMaterializationSchedulerFixture.rejectBeforeAdmission(input, Optional.empty(), access);
                repository.settleAttempt(full.attempt(), full.attempt().fail("validation", Instant.now()),
                        full.generation(), AffectedKeyInsertReadFenceIntegrationTest.event(
                                MaterializationEventType.ATTEMPT_FAILED, header.id()));
                drain.finishAllocationFailure(failure);
            } else {
                var allocated = RetainedMaterializationSchedulerFixture.full(
                        input, access, sourceTable, originalFile, false, drain::issue);
                // This fixture proves protected scheduler/journal admission, not successful Native work.
                var journal = new JdbcWriteCommitJournal(db);
                var intent = AffectedKeyInsertReadFenceIntegrationTest.intent(full, allocated, List.of());
                assertThat(journal.recordIntent(intent)).isEqualTo(WriteCommitState.PENDING);
                assertThat(journal.abortBeforePublication(intent, full.anchor().fencingToken())).isTrue();
                if (settleAfterAdmission(context, full, drain, mode)) {
                    requireAdmittedQuarantineHeld(context, id, hold, sourceTable, originalTag);
                    return;
                }
            }

            // Lose the actual official JDBC-catalog CAS acknowledgement before confirmation.
            var releaseStore = new JdbcMaterializationRetainedReadReleases(db);
            var release = releaseStore.begin(id, RetainedReadRole.TARGET);
            assertThat(release.confirmed()).isFalse();
            assertThat(provider.releaseRetainedRead(release.request()).matches(release.request())).isTrue();
            sourceTable.refresh();
            assertThat(sourceTable.refs()).doesNotContainKey(originalTag);
            assertThat(count(db, id, """
                    SELECT count(*) FROM materialization.retained_read_release_completions WHERE attempt_id=?
                    """)).isZero();
            var recovered = new CoordinatorRetainedReadRelease(fixture.registry(),
                    new JdbcMaterializationRetainedReadReleases(db));
            var confirmed = recovered.release(id, RetainedReadRole.TARGET);
            assertThat(confirmed.confirmed()).isTrue();
            assertThat(confirmed.id()).isEqualTo(release.id());
            assertThat(recovered.release(id, RetainedReadRole.TARGET)).isEqualTo(confirmed);
            assertThat(count(db, id, """
                    SELECT count(*) FROM materialization.retained_read_release_completions WHERE attempt_id=?
                    """)).isOne();
            assertThat(count(db, id, "SELECT count(*) FROM materialization.retained_read_releases WHERE attempt_id=?"))
                    .isOne();
            assertThat(new JdbcMaterializationRetainedReadHolds(db).find(id).orElseThrow()).isEqualTo(hold);
            assertThat(count(db, id, "SELECT count(*) FROM materialization.source_pins WHERE attempt_id=?")).isZero();
            sourceTable.refresh();
            assertThat(sourceTable.currentSnapshot()).isNotNull();
            assertThat(sourceTable.snapshot(snapshot)).isNotNull();
        }
    }

    private static boolean settleAfterAdmission(Context context, AffectedKeyInsertReadFenceIntegrationTest.Reserved full,
            MaterializationRetainedExecutionDrainFixture drain, MaterializationRuntimeQualification mode) throws Exception {
        boolean quarantined = mode == MaterializationRuntimeQualification.ADMITTED_QUARANTINED_HOLDS;
        Instant now = Instant.now();
        context.repository().settleAttempt(full.attempt(),
                quarantined ? full.attempt().quarantine("cancelled", now) : full.attempt().fail("cancelled", now),
                quarantined ? full.generation().quarantine() : full.generation(),
                AffectedKeyInsertReadFenceIntegrationTest.event(quarantined ? MaterializationEventType.ATTEMPT_QUARANTINED
                        : MaterializationEventType.ATTEMPT_FAILED, context.header().id()));
        drain.finish();
        return quarantined;
    }

    private static void requireAdmittedQuarantineHeld(Context context, AttemptId id,
            MaterializationRetainedReadHoldStore.Recorded hold, Table source, String originalTag)
            throws java.sql.SQLException {
        var db = context.fixture().db();
        var repository = context.repository();
        var generation = repository.findGenerationByAttempt(id).orElseThrow();
        assertThat(repository.findAttempt(id).orElseThrow().state()).isEqualTo(AttemptState.QUARANTINED);
        assertThat(generation.state()).isEqualTo(GenerationState.QUARANTINED);
        assertThat(count(db, id, "SELECT count(*) FROM materialization.retained_execution_enrollments WHERE attempt_id=?"))
                .isOne();
        assertThat(count(db, id, "SELECT count(*) FROM materialization.retained_execution_drain_receipts"
                + " WHERE attempt_id=? AND scope_kind IS NULL AND task_count=0")).isOne();
        var releases = new JdbcMaterializationRetainedReadReleases(db);
        assertThat(releases.pendingAfter(Optional.empty(), 1)).isEmpty();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> releases.begin(id, RetainedReadRole.TARGET))
                .hasMessageContaining("begin retained read release").rootCause()
                .hasMessageContaining("original allocation-only drain");
        assertThat(new JdbcMaterializationRetainedReadHolds(db).find(id).orElseThrow()).isEqualTo(hold);
        source.refresh();
        assertThat(source.refs()).containsKey(originalTag);
        assertThat(context.fixture().sdk().tableExists(TableIdentifier.of(context.candidate().schema(),
                context.candidate().table()))).isTrue();
        var horizon = Instant.now().plusSeconds(86400);
        assertThat(repository.findCollectableGenerations(horizon, horizon, 100))
                .noneMatch(candidate -> candidate.id().equals(generation.id()));
    }

    private static void requireCanonicalScope(DataSource db, Selection original) throws java.sql.SQLException {
        var selected = new MaterializationReadScope.SnapshotMember(original.readRelationKey().orElseThrow(),
                original.selectedSnapshot(), original.sourceIdentity(), original.identity().catalogSha256());
        var exact = new MaterializationReadScope("a".repeat(64), List.of(selected));
        try (var connection = db.getConnection(); var query = connection.prepareStatement(
                "SELECT materialization.full_retained_read_scope_matches(?,?,?,?,?)")) {
            query.setBytes(1, exact.canonicalScope());
            query.setString(2, selected.name());
            query.setLong(3, selected.snapshot());
            query.setString(4, selected.sourceIdentity());
            query.setString(5, selected.catalogSha256());
            try (var rows = query.executeQuery()) {
                rows.next();
                assertThat(rows.getBoolean(1)).isTrue();
            }
            query.setString(2, selected.name() + "_different");
            try (var rows = query.executeQuery()) {
                rows.next();
                assertThat(rows.getBoolean(1)).isFalse();
            }
        }
    }

    private static String tag(String pinOwner, long snapshot) {
        return "pangrova_materialization_" + Sha256Digests.sha256Hex(pinOwner).substring(0, 32) + '_' + snapshot;
    }

    private static long count(DataSource db, AttemptId attempt, String sql) throws java.sql.SQLException {
        try (var connection = db.getConnection(); var query = connection.prepareStatement(sql)) {
            query.setObject(1, attempt.value());
            try (var rows = query.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        }
    }
}
