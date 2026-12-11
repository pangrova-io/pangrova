package org.pangrova.coordinator.materialization;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.connector.api.metadata.table.SnapshotRange;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.coordinator.query.execution.MaterializationSchedulerOracle;
import org.pangrova.execution.api.stage.MaterializationReadScope.AppendMember;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.refresh.RefreshContext;
import org.pangrova.materialization.extension.MaterializationExtensionRegistry;
import org.pangrova.materialization.strategy.RefreshSql;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.IcebergReadMode;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.SOURCE;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.rawFile;

/** Real official SDK append rows and protected internal INSERT, not Native execution. */
final class AppendRetainedReadFixture {
    private AppendRetainedReadFixture() {}

    record PhysicalInput(Table source, Table base, long before, long middle, long target, long baseSnapshot,
            List<DataFile> newFiles, List<DataFile> initialFiles) {}

    record RawRow(long id, String group, long amount) {}

    static void exercise(RetainedIncrementalReadFixture.Context context, Table source, Table base,
            List<DataFile> original, SourceSnapshotRef before, MaterializationRuntimeQualification mode)
            throws Exception {
        RetainedIncrementalReadFixture.withChild(context, fixture ->
                qualify(context, fixture, append(source, base, original), before, mode));
    }

    private static PhysicalInput append(Table source, Table base, List<DataFile> original) throws IOException {
        source.refresh();
        base.refresh();
        long before = source.currentSnapshot().snapshotId();
        long baseSnapshot = base.currentSnapshot().snapshotId();
        long oldSequence = source.currentSnapshot().sequenceNumber();
        var newRow = rawFile(source, 2, "x", 5);
        var ignored = rawFile(source, 3, "filtered", 1);
        source.newAppend().appendFile(newRow).appendFile(ignored).commit();
        long middle = source.currentSnapshot().snapshotId();
        // A legitimate manifest append can retain the data sequence number from another writer.
        var duplicate = rawFile(source, 2, "x", 5);
        var writer = ManifestFiles.write(2, source.spec(),
                source.io().newOutputFile(source.location() + "/metadata/imported-" + UUID.randomUUID() + ".avro"), null);
        try (writer) {
            writer.add(duplicate, oldSequence);
        }
        source.newFastAppend().appendManifest(writer.toManifestFile()).commit();
        return new PhysicalInput(source, base, before, middle, source.currentSnapshot().snapshotId(), baseSnapshot,
                List.of(newRow, duplicate, ignored), original);
    }

    private static void qualify(RetainedIncrementalReadFixture.Context context,
            AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, PhysicalInput input,
            SourceSnapshotRef before, MaterializationRuntimeQualification mode) throws Exception {
        var repository = context.repository();
        var provider = context.provider();
        var published = context.published();
        var physical = published.physicalTable();
        var baseSource = new SourceRef("iceberg", physical.catalog(), physical.schema(), physical.table());
        var targetSelected = fixture.selectedAt(SOURCE.schema(), SOURCE.table(), input.target());
        var beforeSelected = fixture.selectedAt(SOURCE.schema(), SOURCE.table(), input.before());
        String tenant = fixture.actor().tenantId();
        var observed = provider.describeExactSelected(SOURCE, tenant, targetSelected, before.policyFingerprint());
        var id = AttemptId.random();
        try (var drain = MaterializationRetainedExecutionDrainFixture.open(fixture.db(), mode)) {
            var next = AffectedKeyInsertReadFenceIntegrationTest.reserve(repository, fixture,
                    repository.findObject(published.object()).orElseThrow(), context.definition(),
                    new AffectedKeyInsertReadFenceIntegrationTest.ReservationInput(
                            id, observed, RefreshKind.INCREMENTAL_APPEND_ONLY, Optional.of(published),
                            context.destination()),
                    new AffectedKeyInsertReadFenceIntegrationTest.ReservationFence(context.epoch(), drain.incarnation(),
                            Optional.empty(), CommandId.random()), List.of());
            var logicalBase = RetainedIncrementalReadFixture.originalBase(fixture, published);
            var baseSelected = logicalBase.read();
            assertThat(logicalBase.source()).isEqualTo(baseSource);
            assertThat(baseSelected.snapshotId().orElseThrow()).isEqualTo(input.baseSnapshot());
            var baseObserved = logicalBase.token();
            assertThat(baseObserved.policyFingerprint()).isNotEqualTo(before.policyFingerprint());
            repository.pinReader(new ReaderPin(published.id(), ReaderId.refreshAttempt(id),
                    "materialization-attempt:" + id.value(), Instant.now().plusSeconds(900), Instant.now()));
            var pins = drain.acquireInterval(fixture, next, published, List.of(
                    new MaterializationRetainedExecutionDrainFixture.SelectedInput(
                            RetainedReadRole.TARGET, SOURCE, observed, targetSelected),
                    new MaterializationRetainedExecutionDrainFixture.SelectedInput(
                            RetainedReadRole.BEFORE, SOURCE, before, beforeSelected),
                    new MaterializationRetainedExecutionDrainFixture.SelectedInput(RetainedReadRole.BASE_PHYSICAL, baseSource,
                            baseObserved, baseSelected)));
            var change = provider.changeSet(pins.get(RetainedReadRole.BEFORE), pins.get(RetainedReadRole.TARGET), ChangeSetMode.APPEND_ONLY);
            var proof = provider.verify(pins.get(RetainedReadRole.BEFORE), pins.get(RetainedReadRole.TARGET), change);
            assertThat(proof.complete()).isTrue();
            verifyRows(input);

            var key = PlanningSnapshotSelectors.tableKey(SOURCE.catalog(), SOURCE.schema(), SOURCE.table());
            var selection = fixture.actor().withSourceSnapshots(Map.of(key, input.target()));
            var original = fixture.compiler(selection).compileDefinitionQuery(context.definition().sql());
            assertThat(original.isAppendOnlyScanCompatible()).isTrue();
            var strategy = MaterializationExtensionRegistry.discover(AppendRetainedReadFixture.class.getClassLoader())
                    .strategy(RefreshKind.INCREMENTAL_APPEND_ONLY.strategyId());
            var plan = strategy.plan(new RefreshContext(context.definition(), Optional.of(published),
                    next.attempt().sourceVector(), context.destination(), Map.of(SOURCE, change), Optional.of(proof),
                    CoordinatorMaterializationPlanner.partitionAlignment(original), Optional.of(new org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Base(
                            published.id(), published.producingAttempt()))));
            strategy.verify(plan, proof);
            var baseRead = new MaterializationAdmissionEvidence.BaseRead(published, pins.get(RetainedReadRole.BASE_PHYSICAL),
                    pins.get(RetainedReadRole.BEFORE));

            // Current tables advance after original holds. Neither later snapshot is part of the admitted read.
            var included = new ArrayList<String>();
            input.newFiles().subList(0, 2).forEach(file -> included.add(file.path().toString()));
            try (var baseFiles = input.base().newScan().useSnapshot(input.baseSnapshot()).planFiles()) {
                baseFiles.forEach(file -> included.add(file.file().path().toString()));
            }
            var excluded = new ArrayList<String>();
            input.initialFiles().forEach(file -> excluded.add(file.path().toString()));
            input.source().refresh();
            var laterSource = rawFile(input.source(), 9, "future-source", 99);
            input.source().newAppend().appendFile(laterSource).commit();
            input.base().refresh();
            var laterBase = rawFile(input.base(), 8, "future-base", 88);
            input.base().newAppend().appendFile(laterBase).commit();
            excluded.add(laterSource.path().toString());
            excluded.add(laterBase.path().toString());

            var allocated = RetainedMaterializationSchedulerFixture.interval(
                    new RetainedMaterializationSchedulerFixture.Input(fixture, next, context.definition(), plan,
                            provider, pins.get(RetainedReadRole.TARGET), context.admissions()), baseRead,
                    fixture.sourceAuthority(), included, excluded, result -> {
                        verifyScope(result, fixture, input, key, physical, context.destination(), plan.canonicalSql(),
                                beforeSelected.sourceIdentity(), targetSelected.sourceIdentity());
                        drain.issue(result);
                    });
            var interval = allocated.admission().connectorInterval().orElseThrow();
            assertThat(interval.mode()).isEqualTo(ChangeSetMode.APPEND_ONLY);
            assertThat(interval.changeSetSha256()).isEqualTo(change.planFingerprint());
            assertThat(interval.proofSha256()).isEqualTo(proof.proofFingerprint());
            assertThat(interval.targetRead()).isTrue();

            var journal = new JdbcWriteCommitJournal(fixture.db());
            var intent = AffectedKeyInsertReadFenceIntegrationTest.intent(next, allocated, List.of());
            assertThat(journal.recordIntent(intent)).isEqualTo(WriteCommitState.PENDING);
            assertThat(journal.abortBeforePublication(intent, next.anchor().fencingToken())).isTrue();
            repository.settleAttempt(next.attempt(), next.attempt().fail("cancelled", Instant.now()), next.generation(),
                    AffectedKeyInsertReadFenceIntegrationTest.event(
                            MaterializationEventType.ATTEMPT_FAILED, published.object()));
            if (mode.maintenanceRelease()) {
                RetainedIncrementalReadFixture.requireNoReleaseCandidate(fixture, id);
            }
            drain.finish();
            if (mode.maintenanceRelease()) {
                RetainedIncrementalReadFixture.verifyMaintenanceRelease(
                        fixture, context.provider(), input.source(), input.base(), id);
            } else {
                RetainedIncrementalReadFixture.verifyRelease(
                        fixture, context.provider(), input.source(), input.base(), id);
            }
        }
    }

    private static void verifyScope(MaterializationSchedulerOracle.Prepared result,
            AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, PhysicalInput input, String key,
            org.pangrova.materialization.api.domain.PhysicalTableRef physical,
            org.pangrova.materialization.api.domain.PhysicalTableRef destination, String planSql,
            String beforeIdentity, String targetIdentity) {
        var member = (AppendMember) result.scope().readScope().requireSource(key);
        assertThat(member.beforeSnapshot()).isEqualTo(input.before());
        assertThat(member.beforeIdentity()).isEqualTo(beforeIdentity);
        assertThat(member.selected().snapshot()).isEqualTo(input.target());
        assertThat(member.selected().sourceIdentity()).isEqualTo(targetIdentity);
        result.splits().forEach(split -> {
            var detail = DataSplitProtoCodec.fileDetail(split.data()).getIceberg();
            if (detail.getReadMode() == IcebergReadMode.ICEBERG_READ_MODE_INCREMENTAL) {
                assertThat(detail.getFromSnapshotId()).isEqualTo(input.before());
                assertThat(detail.getToSnapshotId()).isEqualTo(input.target());
            } else {
                assertThat(detail.getSnapshotId()).isEqualTo(input.baseSnapshot());
            }
        });
        assertThatThrownBy(() -> result.scope().requireSession(fixture.actor()
                .withSourceSnapshots(Map.of(key, input.target()))))
                .hasMessageContaining("selected snapshot or range");
        var wrongRead = fixture.actor().withSourceSnapshots(Map.of(
                PlanningSnapshotSelectors.tableKey(physical.catalog(), physical.schema(), physical.table()),
                input.baseSnapshot())).withSourceIncrementalRanges(Map.of(
                        key, new SnapshotRange(input.middle(), input.target())));
        var alternative = fixture.compile("INSERT INTO "
                        + RefreshSql.qualified(destination) + " " + planSql,
                wrongRead, fixture.sourceAuthority());
        assertThatThrownBy(() -> RetainedScanEvidence.requireInsertInput(
                result.scope().readScope(), alternative.plan(), alternative.compiler()))
                .hasMessageContaining("exact source binding");
    }

    private static void verifyRows(PhysicalInput input) throws IOException {
        var base = new ArrayList<RawRow>();
        try (var files = input.base().newScan().useSnapshot(input.baseSnapshot()).planFiles()) {
            for (var file : files) base.addAll(read(input.base(), file.file()));
        }
        var delta = new ArrayList<RawRow>();
        try (var files = input.source().newIncrementalAppendScan().fromSnapshotExclusive(input.before())
                .toSnapshot(input.target()).planFiles()) {
            for (var file : files) {
                assertThat(file.deletes()).isEmpty();
                delta.addAll(read(input.source(), file.file()));
            }
        }
        var fresh = new ArrayList<RawRow>();
        try (var files = input.source().newScan().useSnapshot(input.target()).planFiles()) {
            for (var file : files) fresh.addAll(read(input.source(), file.file()));
        }
        base.addAll(delta.stream().filter(row -> row.amount() >= 4).toList());
        assertThat(base).containsExactlyInAnyOrderElementsOf(fresh.stream().filter(row -> row.amount() >= 4).toList());
        assertThat(base).containsExactlyInAnyOrder(new RawRow(1, "x", 4), new RawRow(2, "x", 5),
                new RawRow(2, "x", 5));
    }

    private static List<RawRow> read(Table table, DataFile file) throws IOException {
        var result = new ArrayList<RawRow>();
        try (CloseableIterable<Record> rows = Parquet.read(table.io().newInputFile(file.path().toString()))
                .project(table.schema()).createReaderFunc(schema -> GenericParquetReaders.buildReader(
                        table.schema(), schema)).build()) {
            rows.forEach(row -> result.add(new RawRow(((Number) row.getField("id")).longValue(),
                    row.getField("group_key") == null ? null : row.getField("group_key").toString(),
                    ((Number) row.getField("amount")).longValue())));
        }
        return result;
    }
}
