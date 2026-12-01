package org.pangrova.coordinator.materialization;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.PartitionChange;
import org.pangrova.connector.api.materialization.PartitionValue;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.SnapshotRange;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.connector.iceberg.IcebergMaterializationSourceProvider;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Role;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.refresh.RefreshContext;
import org.pangrova.materialization.extension.MaterializationExtensionRegistry;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadHoldStore;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationPlanAdmissions;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadHolds;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadReleases;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.query.api.session.QuerySession;

import javax.sql.DataSource;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.SOURCE;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.aggregateFile;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.rawFile;

/** Actual official SDK rows and private control-plane retained partition admission, not Native execution. */
final class PartitionRetainedReadFixture {
    private PartitionRetainedReadFixture() {}

    record Context(AffectedKeyInsertReadFenceIntegrationTest.Fixture original,
            JdbcMaterializationRepository repository, IcebergMaterializationSourceProvider provider,
            JdbcMaterializationPlanAdmissions admissions, DefinitionRevision definition, Generation published,
            PhysicalTableRef destination, long epoch) {}

    record PhysicalInput(Table source, Table base, long before, long target, long baseSnapshot,
            List<DataFile> added, boolean changed) {}

    private record Aggregate(long count, long total) {
        Aggregate add(Aggregate other) { return new Aggregate(count + other.count, total + other.total); }
    }

    static List<DataFile> initialSource(Table source) throws IOException {
        return List.of(rawFile(source, 1, "x", 4), rawFile(source, 2, "removed", 7),
                rawFile(source, 3, "unchanged", 9), rawFile(source, 4, "unchanged", 9),
                rawFile(source, 5, null, 6));
    }

    static List<DataFile> initialBase(Table base) throws IOException {
        return List.of(aggregateFile(base, "x", 1, 4), aggregateFile(base, "removed", 1, 7),
                aggregateFile(base, "unchanged", 2, 18), aggregateFile(base, null, 1, 6));
    }

    static void exercise(Context context, Table source, Table base, List<DataFile> initial,
            SourceSnapshotRef before, MaterializationRuntimeQualification mode) throws Exception {
        var old = context.original();
        var actor = old.actor();
        var lifetime = new TestConnectorQuery("partition-retained-" + UUID.randomUUID(),
                actor.userIdentity().principal(), actor.tenantId(), actor.sessionProperties());
        old.metadata().beginQuery(lifetime.metadataSession());
        try {
            var nextActor = new QuerySession(lifetime.authority().queryId(), actor.sessionProperties(),
                    actor.userIdentity(), actor.tenantId(), Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture())
                    .withQueryAuthority(lifetime.authority()).withInternalMaterializationExecution();
            var fixture = new AffectedKeyInsertReadFenceIntegrationTest.Fixture(
                    old.db(), old.sdk(), old.registry(), old.metadata(), nextActor);
            var input = mutate(source, base, initial,
                    mode == MaterializationRuntimeQualification.PARTITION_RELEASE_CHANGED);
            qualify(context, fixture, input, before, mode);
        } finally {
            lifetime.seal();
            old.metadata().cleanupQuery(lifetime.authority());
            lifetime.retire();
        }
    }

    private static PhysicalInput mutate(Table source, Table base, List<DataFile> initial, boolean changed)
            throws IOException {
        source.refresh();
        base.refresh();
        long before = source.currentSnapshot().snapshotId();
        long baseSnapshot = base.currentSnapshot().snapshotId();
        List<DataFile> added = List.of();
        if (changed) {
            added = List.of(rawFile(source, 1, "x", 5), rawFile(source, 6, "new", 11),
                    rawFile(source, 5, null, 8));
            var overwrite = source.newOverwrite().deleteFile(initial.get(0)).deleteFile(initial.get(1))
                    .deleteFile(initial.get(4));
            added.forEach(overwrite::addFile);
            overwrite.commit();
        }
        source.refresh();
        return new PhysicalInput(source, base, before, source.currentSnapshot().snapshotId(),
                baseSnapshot, added, changed);
    }

    private static void qualify(Context context, AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            PhysicalInput input, SourceSnapshotRef before, MaterializationRuntimeQualification mode) throws Exception {
        var repository = context.repository();
        var provider = context.provider();
        var published = context.published();
        var source = published.physicalTable();
        var baseSource = new SourceRef("iceberg", source.catalog(), source.schema(), source.table());
        var targetSelected = fixture.selectedAt(SOURCE.schema(), SOURCE.table(), input.target());
        var beforeSelected = fixture.selectedAt(SOURCE.schema(), SOURCE.table(), input.before());
        var baseSelected = fixture.selectedAt(baseSource.schema(), baseSource.table(), input.baseSnapshot());
        String tenant = fixture.actor().tenantId();
        var observed = provider.describeExactSelected(SOURCE, tenant, targetSelected, before.policyFingerprint());
        var baseObserved = provider.describeExactSelected(baseSource, tenant, baseSelected, before.policyFingerprint());
        var id = AttemptId.random();
        try (var drain = MaterializationRetainedExecutionDrainFixture.open(fixture.db(), mode)) {
            var next = AffectedKeyInsertReadFenceIntegrationTest.reserve(repository, fixture,
                    repository.findObject(published.object()).orElseThrow(), context.definition(),
                    new AffectedKeyInsertReadFenceIntegrationTest.ReservationInput(
                            id, observed, RefreshKind.INCREMENTAL_PARTITION_REPLACE, Optional.of(published),
                            context.destination()),
                    new AffectedKeyInsertReadFenceIntegrationTest.ReservationFence(context.epoch(), drain.incarnation(),
                            Optional.empty(), CommandId.random()), List.of());
            repository.pinReader(new ReaderPin(published.id(), ReaderId.refreshAttempt(id),
                    "materialization-attempt:" + id.value(), Instant.now().plusSeconds(900), Instant.now()));
            var pins = drain.acquirePartition(fixture, next, published, List.of(
                    new MaterializationRetainedExecutionDrainFixture.SelectedInput(
                            Role.TARGET, SOURCE, observed, targetSelected),
                    new MaterializationRetainedExecutionDrainFixture.SelectedInput(
                            Role.BEFORE, SOURCE, before, beforeSelected),
                    new MaterializationRetainedExecutionDrainFixture.SelectedInput(Role.BASE_PHYSICAL, baseSource,
                            baseObserved, baseSelected)));
            var change = provider.changeSet(pins.get(Role.BEFORE), pins.get(Role.TARGET),
                    ChangeSetMode.PARTITION_REPLACE);
            var proof = provider.verify(pins.get(Role.BEFORE), pins.get(Role.TARGET), change);
            assertThat(proof.complete()).isTrue();
            verifyRows(input, change);
            var key = PlanningSnapshotSelectors.tableKey(SOURCE.catalog(), SOURCE.schema(), SOURCE.table());
            var targetSession = fixture.actor().withSourceSnapshots(Map.of(key, input.target()));
            var original = fixture.compiler(targetSession).compileDefinitionQuery(context.definition().sql());
            var alignment = CoordinatorMaterializationPlanner.partitionAlignment(original);
            var strategy = MaterializationExtensionRegistry.discover(
                    PartitionRetainedReadFixture.class.getClassLoader())
                    .strategy(RefreshKind.INCREMENTAL_PARTITION_REPLACE.strategyId());
            var plan = strategy.plan(new RefreshContext(context.definition(), Optional.of(published),
                    next.attempt().sourceVector(), context.destination(), Map.of(SOURCE, change), Optional.of(proof),
                    alignment));
            strategy.verify(plan, proof);
            var baseRead = new MaterializationAdmissionEvidence.BaseRead(published,
                    pins.get(Role.BASE_PHYSICAL), pins.get(Role.BEFORE));

            var included = files(input.base(), input.baseSnapshot());
            if (input.changed()) input.added().forEach(file -> included.add(file.path().toString()));
            var excluded = input.changed() ? new ArrayList<String>() : files(input.source(), input.target());
            var laterSource = rawFile(input.source(), 1000, "future", 999);
            input.source().newAppend().appendFile(laterSource).commit();
            requireFullFenceRejectsRange(fixture, input, pins.get(Role.TARGET));
            var laterBase = aggregateFile(input.base(), "future-base", 1, 999);
            input.base().newAppend().appendFile(laterBase).commit();
            excluded.add(laterSource.path().toString());
            excluded.add(laterBase.path().toString());

            var allocated = RetainedMaterializationSchedulerFixture.partition(
                    new RetainedMaterializationSchedulerFixture.Input(fixture, next, context.definition(), plan,
                            provider, pins.get(Role.TARGET), context.admissions()), baseRead,
                    fixture.authority(published.physicalTable()), included, excluded, drain::issue);
            var interval = allocated.admission().connectorInterval().orElseThrow();
            assertThat(allocated.admission().affectedMembershipSha256()).isEmpty();
            assertThat(interval.changeSetSha256()).isEqualTo(change.planFingerprint());
            assertThat(interval.proofSha256()).isEqualTo(proof.proofFingerprint());
            assertThat(interval.strategyVersion()).isEqualTo(proof.strategyVersion());
            assertThat(interval.targetRead()).isEqualTo(input.changed());

            var journal = new JdbcWriteCommitJournal(fixture.db());
            var intent = AffectedKeyInsertReadFenceIntegrationTest.intent(next, allocated, List.of());
            assertThat(journal.recordIntent(intent)).isEqualTo(WriteCommitState.PENDING);
            assertThat(journal.abortBeforePublication(intent, next.anchor().fencingToken())).isTrue();
            repository.settleAttempt(next.attempt(), next.attempt().fail("cancelled", Instant.now()), next.generation(),
                    AffectedKeyInsertReadFenceIntegrationTest.event(
                            MaterializationEventType.ATTEMPT_FAILED, published.object()));
            drain.finish();
            release(fixture, context, input, id);
        }
    }

    private static void requireFullFenceRejectsRange(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            PhysicalInput input, org.pangrova.connector.api.materialization.PinnedSource target) {
        input.source().refresh();
        long end = input.source().currentSnapshot().snapshotId();
        var session = fixture.connectorSession(SOURCE.schema());
        var metadata = fixture.registry().metadataForQuery(SOURCE.catalog(), session);
        var handle = metadata.getPhysicalTableHandle(session, new SchemaTableName(SOURCE.schema(), SOURCE.table()))
                .withIncrementalRange(new SnapshotRange(input.target(), end));
        var selection = metadata.bindRead(session, handle);
        assertThat(selection.snapshotId().orElseThrow()).isEqualTo(end);
        var deployment = org.pangrova.coordinator.metadata.RetainedCatalogDeployment
                .open(fixture.registry(), SOURCE.catalog(), target.tenant());
        var key = PlanningSnapshotSelectors.tableKey(SOURCE.catalog(), SOURCE.schema(), SOURCE.table());
        var fence = QuerySession.SnapshotReadFence.forSources(Map.of(key,
                new QuerySession.RetainedReadSelection(end, selection.sourceIdentity(), deployment.fingerprint())),
                "a".repeat(64));
        var range = new SplitSourceDescriptor(SOURCE.catalog(), SOURCE.schema(), SOURCE.table(), Constraint.EMPTY,
                List.of("id"), Optional.of(selection));
        assertThatThrownBy(() -> RetainedScanEvidence.requireComplete(fence, List.of(range)))
                .hasMessageContaining("lost exact source binding");
    }

    private static void verifyRows(PhysicalInput input, ChangeSetPlan change) throws IOException {
        var original = rawAggregate(input.source(), input.before());
        var base = new HashMap<String, Aggregate>();
        read(input.base(), input.baseSnapshot(), row -> base.put(
                row.getField("g") == null ? null : row.getField("g").toString(),
                new Aggregate(((Number) row.getField("n")).longValue(), ((Number) row.getField("total")).longValue())));
        assertThat(base).isEqualTo(original);
        var target = rawAggregate(input.source(), input.target());
        var members = input.changed() ? new HashSet<>(Arrays.asList("x", "removed", "new", null))
                : new HashSet<String>();
        assertThat(change.changedPartitions()).containsExactlyInAnyOrderElementsOf(members.stream()
                .map(group -> new PartitionChange(List.of(new PartitionValue("group_key",
                        group == null ? null : "'" + group + "'")))).toList());
        var incremental = new HashMap<>(base);
        members.forEach(incremental::remove);
        target.forEach((group, aggregate) -> {
            if (members.contains(group)) incremental.put(group, aggregate);
        });
        assertThat(incremental).isEqualTo(target);
        assertThat(target.get("unchanged")).isEqualTo(new Aggregate(2, 18));
        assertThat(target.get(null)).isEqualTo(new Aggregate(1, input.changed() ? 8 : 6));
        assertThat(target.containsKey("removed")).isEqualTo(!input.changed());
    }

    private static Map<String, Aggregate> rawAggregate(Table table, long snapshot) throws IOException {
        var result = new HashMap<String, Aggregate>();
        read(table, snapshot, row -> result.merge(row.getField("group_key") == null ? null
                : row.getField("group_key").toString(),
                new Aggregate(1, ((Number) row.getField("amount")).longValue()), Aggregate::add));
        return result;
    }

    private static void read(Table table, long snapshot, Consumer<Record> consumer) throws IOException {
        try (var scans = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var file : scans) {
                assertThat(file.deletes()).isEmpty();
                try (CloseableIterable<Record> rows = Parquet.read(
                                table.io().newInputFile(file.file().path().toString()))
                        .project(table.schema()).createReaderFunc(
                                schema -> GenericParquetReaders.buildReader(table.schema(), schema))
                        .build()) {
                    rows.forEach(consumer);
                }
            }
        }
    }

    private static ArrayList<String> files(Table table, long snapshot) throws IOException {
        var result = new ArrayList<String>();
        try (var scans = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var file : scans) result.add(file.file().path().toString());
        }
        return result;
    }

    private static void release(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, Context context,
            PhysicalInput input, AttemptId id) throws Exception {
        var db = fixture.db();
        var store = new JdbcMaterializationRetainedReadReleases(db);
        var original = new JdbcMaterializationRetainedReadHolds(db).find(id).orElseThrow();
        assertThat(original.states().values()).containsOnly(MaterializationRetainedReadHoldStore.State.HELD);
        assertThat(count(db, id, "SELECT count(*) FROM materialization.source_pins WHERE attempt_id=?")).isZero();
        assertBaseReader(db, id, true);
        var first = store.begin(id, Role.BEFORE);
        assertThat(context.provider().releaseRetainedRead(first.request()).matches(first.request())).isTrue();
        var recovered = new CoordinatorRetainedReadRelease(fixture.registry(),
                new JdbcMaterializationRetainedReadReleases(db));
        assertThat(recovered.release(id, Role.BEFORE).id()).isEqualTo(first.id());
        assertBaseReader(db, id, true);
        assertThat(recovered.release(id, Role.TARGET).confirmed()).isTrue();
        assertBaseReader(db, id, true);
        assertThat(recovered.release(id, Role.BASE_PHYSICAL).confirmed()).isTrue();
        assertBaseReader(db, id, false);
        assertThat(count(db, id, "SELECT count(*) FROM materialization.retained_read_release_completions WHERE attempt_id=?"))
                .isOne();
        assertThat(new JdbcMaterializationRetainedReadHolds(db).find(id).orElseThrow()).isEqualTo(original);
        for (var role : original.reservation().scope().roles()) {
            var selection = original.reservation().selection(role);
            var table = role == Role.BASE_PHYSICAL ? input.base() : input.source();
            table.refresh();
            String tag = "pangrova_materialization_" + Sha256Digests.sha256Hex(
                    selection.expectedPin(original.reservation().scope()).pinOwner()).substring(0, 32)
                    + '_' + selection.selectedSnapshot();
            assertThat(table.refs()).doesNotContainKey(tag);
            assertThat(table.snapshot(selection.selectedSnapshot())).isNotNull();
        }
    }

    private static void assertBaseReader(DataSource db, AttemptId id, boolean expected) throws java.sql.SQLException {
        assertThat(count(db, id, """
                SELECT count(*) FROM materialization.reader_pins p
                WHERE p.reader_kind='REFRESH_ATTEMPT' AND p.reader_id=CAST(? AS text)
                """)).isEqualTo(expected ? 1 : 0);
    }

    private static long count(DataSource db, AttemptId id, String sql) throws java.sql.SQLException {
        try (var connection = db.getConnection(); var query = connection.prepareStatement(sql)) {
            query.setObject(1, id.value());
            try (var rows = query.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        }
    }
}
