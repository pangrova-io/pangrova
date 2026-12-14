package org.pangrova.coordinator.materialization;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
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
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.refresh.RefreshContext;
import org.pangrova.materialization.extension.MaterializationExtensionRegistry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.query.api.session.QuerySession;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.SOURCE;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.aggregateFile;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.rawFile;

/** Actual official SDK rows and private control-plane retained partition admission, not Native execution. */
final class PartitionRetainedReadFixture {
    private PartitionRetainedReadFixture() {}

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

    static void exercise(RetainedIncrementalReadFixture.Context context, Table source, Table base,
            List<DataFile> initial, SourceSnapshotRef before, MaterializationRuntimeQualification mode) throws Exception {
        RetainedIncrementalReadFixture.withChild(context, fixture -> qualify(context, fixture,
                mutate(source, base, initial, mode == MaterializationRuntimeQualification.PARTITION_RELEASE_CHANGED),
                before, mode));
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

    private static void qualify(RetainedIncrementalReadFixture.Context context, AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            PhysicalInput input, SourceSnapshotRef before, MaterializationRuntimeQualification mode) throws Exception {
        var repository = context.repository();
        var provider = context.provider();
        var published = context.published();
        var source = published.physicalTable();
        var baseSource = new SourceRef("iceberg", source.catalog(), source.schema(), source.table());
        var targetSelected = fixture.selectedAt(SOURCE.schema(), SOURCE.table(), input.target());
        var beforeSelected = fixture.selectedAt(SOURCE.schema(), SOURCE.table(), input.before());
        String tenant = fixture.actor().tenantId();
        var observed = provider.describeExactSelected(SOURCE, tenant, targetSelected, before.policyFingerprint());
        var id = AttemptId.random();
        try (var drain = MaterializationRetainedExecutionDrainFixture.open(fixture.db(), mode)) {
            var next = AffectedKeyInsertReadFenceIntegrationTest.reserve(repository, fixture,
                    repository.findObject(published.object()).orElseThrow(), context.definition(),
                    new AffectedKeyInsertReadFenceIntegrationTest.ReservationInput(
                            id, observed, RefreshKind.INCREMENTAL_PARTITION_REPLACE, Optional.of(published),
                            context.destination()),
                    new AffectedKeyInsertReadFenceIntegrationTest.ReservationFence(context.epoch(), drain.incarnation(),
                            Optional.empty(), CommandId.random()), List.of());
            var logicalBase = RetainedIncrementalReadFixture.originalBase(fixture, published);
            var baseSelected = logicalBase.read();
            assertThat(logicalBase.source()).isEqualTo(baseSource);
            assertThat(baseSelected.snapshotId().orElseThrow()).isEqualTo(input.baseSnapshot());
            var baseObserved = logicalBase.token();
            assertThat(baseObserved.policyFingerprint()).isNotEqualTo(before.policyFingerprint());
            var pins = drain.acquireInterval(fixture, next, published);
            assertThat(pins.get(RetainedReadRole.BASE_PHYSICAL).snapshot().hasSameShape(baseObserved)).isTrue();
            assertThat(pins.get(RetainedReadRole.BEFORE).snapshot()).isEqualTo(before);
            assertThat(pins.get(RetainedReadRole.TARGET).snapshot()).isEqualTo(observed);
            var change = provider.changeSet(pins.get(RetainedReadRole.BEFORE), pins.get(RetainedReadRole.TARGET),
                    ChangeSetMode.PARTITION_REPLACE);
            var proof = provider.verify(pins.get(RetainedReadRole.BEFORE), pins.get(RetainedReadRole.TARGET), change);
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
                    alignment, Optional.of(new org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Base(
                            published.id(), published.producingAttempt()))));
            strategy.verify(plan, proof);
            var baseRead = new MaterializationAdmissionEvidence.BaseRead(published,
                    pins.get(RetainedReadRole.BASE_PHYSICAL), pins.get(RetainedReadRole.BEFORE));

            var included = files(input.base(), input.baseSnapshot());
            var excluded = input.changed() ? new ArrayList<String>() : files(input.source(), input.target());
            if (input.changed()) {
                // The NULL partition is replaced. Its all-null base file cannot pass the pushed IS NOT NULL.
                var scan = input.base().newScan().useSnapshot(input.baseSnapshot())
                        .filter(org.apache.iceberg.expressions.Expressions.notNull("g"));
                try (var candidates = scan.planFiles()) {
                    excluded.addAll(included);
                    for (var task : candidates) excluded.remove(task.file().path().toString());
                }
                assertThat(excluded).hasSize(1);
                included.removeAll(excluded);
                input.added().forEach(file -> included.add(file.path().toString()));
            }
            var laterSource = rawFile(input.source(), 1000, "future", 999);
            input.source().newAppend().appendFile(laterSource).commit();
            requireFullFenceRejectsRange(fixture, input, pins.get(RetainedReadRole.TARGET));
            var laterBase = aggregateFile(input.base(), "future-base", 1, 999);
            input.base().newAppend().appendFile(laterBase).commit();
            excluded.add(laterSource.path().toString());
            excluded.add(laterBase.path().toString());

            var allocated = RetainedMaterializationSchedulerFixture.interval(
                    new RetainedMaterializationSchedulerFixture.Input(fixture, next, context.definition(), plan,
                            provider, pins.get(RetainedReadRole.TARGET), context.admissions()), baseRead,
                    fixture.sourceAuthority(), included, excluded, drain::issue);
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
            RetainedIncrementalReadFixture.verifyRelease(fixture, context.provider(), input.source(), input.base(), id);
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
        var range = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName(SOURCE.catalog(), SOURCE.schema(), SOURCE.table())), Constraint.EMPTY, List.of("id"), Optional.of(selection));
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

}
