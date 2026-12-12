package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.protocol.catalog.enums.IcebergCompactionGroupKind;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Exact ordinary SDK physical and logical row evidence for sorted local compaction. */
class IcebergCompactionDeleteCoverageTest {
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    @TempDir Path warehouse;

    @Test
    void sortedCompactionMaterializesTheUnionOfOrdinaryPositionDeletes() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("compact"));
            Table table = catalog.createTable(TableIdentifier.of("compact", "items"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            exercise(table);
        }
    }

    @Test
    void privateDeleteAwareSdkStagePreservesExactAttachmentsAndPhysicalReadBudget() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("compact"));
            Table table = catalog.createTable(TableIdentifier.of("compact", "delete_aware"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            String partial = appendRows(table);
            String all = appendRows(table);
            var row = GenericRecord.create(SCHEMA);
            row.setField("id", 2L);
            var equality = IcebergDeleteWriter.buildEqualityDeleteFile(table, new int[]{1}, SCHEMA, List.of(row));
            table.newRowDelta().addDeletes(equality).commit();
            table.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(
                    table, partial, List.of(1L, 3L, 5L))).commit();
            table.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(table, all,
                    java.util.stream.LongStream.range(0, 10).boxed().toList())).commit();
            table.refresh();
            long snapshot = table.currentSnapshot().snapshotId();
            var tasks = new ArrayList<org.apache.iceberg.FileScanTask>();
            try (var scan = table.newScan().useSnapshot(snapshot).planFiles()) {
                scan.forEach(tasks::add);
            }
            var limits = new IcebergCompactionDataStage.Limits(8, 8L * 1024 * 1024, 8,
                    8L * 1024 * 1024, 2L * 1024 * 1024);
            var planner = IcebergCompactionMaintenance.configuredRetainedDeleteAwarePlanning(table);
            var metadata = ((org.apache.iceberg.BaseTable) table).operations().current();
            var identity = org.pangrova.connector.iceberg.handle.IcebergTableIdentity.of(metadata);
            var version = org.pangrova.connector.iceberg.handle.IcebergTableIdentity.currentVersion(metadata);
            var run = new org.pangrova.connector.api.metadata.ConnectorMaintenanceRun(UUID.randomUUID(),
                    UUID.randomUUID(), "leader", 1L, version.token());
            var budget = new org.pangrova.connector.api.compaction.CompactionPlan.Budget(4,
                    64 * 1024, 8, 8L * 1024 * 1024, 32L * 1024 * 1024, 8, 8L * 1024 * 1024);
            var plan = planner.plan(run, identity, budget, () -> {});
            var groups = new ArrayList<org.pangrova.connector.api.compaction.CompactionPlan.Group>();
            planner.planPages(plan, () -> {}).orElseThrow().visit(page -> groups.addAll(page.groups()));
            assertThat(groups).hasSize(2).allMatch(group -> group.inputFiles() == 3
                    && org.pangrova.protocol.catalog.IcebergCompactionAdmission.isDeleteAwareReference(group)
                    && !IcebergCompactionGroupCodec.isOrdinaryReference(group));
            var role = new org.pangrova.connector.iceberg.IcebergSdkCompactionPlanningFormat();
            assertThat(groups).allMatch(group -> role.groupKind(group)
                    == IcebergCompactionGroupKind.DELETE_AWARE);
            var worker = IcebergCompactionMaintenance.configuredRetainedPlanning(table);
            for (var group : groups) {
                var attempt = new org.pangrova.connector.api.compaction.CompactionStage.Attempt(plan, group,
                        UUID.randomUUID());
                var originalInput = worker.verifiedInput(attempt);
                assertThat(originalInput.members()).hasSize(3);
                // Each physical file owns the actual one fixed-width equality key and its 3 or 10 positions.
                assertThat(originalInput.deletePayloadBytes()).isIn(64L, 176L);
                var receipt = worker.stage(attempt, () -> {});
                var measured = IcebergCompactionResult.deleteEffect(receipt.receiptReference());
                assertThat(measured.inputRows()).isEqualTo(10L);
                assertThat(measured.survivingRows()).isIn(0L, 6L);
            }
            var selection = IcebergCompactionDeleteInputs.verify(table, snapshot, tasks, limits);
            assertThat(selection.physicalRows()).isEqualTo(20L);
            assertThat(selection.objects()).hasSize(5);
            assertThat(selection.deletePayloadBytes()).isEqualTo(176L);
            assertThat(selection.plannedReadBytes()).isEqualTo(selection.uniqueInputBytes()
                    + equality.fileSizeInBytes());
            var wire = IcebergCompactionGroupCodec.encodeDeleteAware(table, snapshot, tasks, limits);
            var originalProof = IcebergCompactionGroupCodec.decodeDeleteAwareInput(table, snapshot, wire.bytes(),
                    wire.sha256(), limits);
            var decoded = originalProof.tasks();
            assertThat(originalProof.proofs()).hasSize(2)
                    .allMatch(proof -> proof.deletes().stream().allMatch(delete -> delete.dataSequence() > 0
                            && delete.fileSequence() > 0));
            assertThat(decoded).hasSize(2).allMatch(task -> task.deletes().size() == 2);
            assertThat(IcebergCompactionDeleteInputs.verify(table, snapshot, decoded, limits)).isEqualTo(selection);
            IcebergCompactionDataStage.DeleteAwareResult result;
            try (var stage = new IcebergCompactionDataStage(table, snapshot, decoded, UUID.randomUUID(),
                    limits, () -> {})) {
                result = stage.executeDeleteAware(() -> {});
                assertThat(result.inputRows()).isEqualTo(20L);
                assertThat(result.survivingRows()).isEqualTo(6L);
                assertThat(result.files().stream().mapToLong(org.apache.iceberg.DataFile::recordCount).sum())
                        .isEqualTo(6L);
                assertThat(result.files()).isNotEmpty();
            }
            var effect = IcebergCompactionResult.deleteEffect(IcebergCompactionResult.deleteReference(result,
                    table.spec()));
            IcebergCompactionSettlementAccounting.verifyDeleteAware(table, decoded, result.files(), effect,
                    org.apache.iceberg.FileFormat.PARQUET, () -> {});
            var emptyInput = decoded.stream().filter(task -> task.file().location().equals(all)).toList();
            try (var stage = new IcebergCompactionDataStage(table, snapshot, emptyInput, UUID.randomUUID(),
                    limits, () -> {})) {
                var empty = stage.executeDeleteAware(() -> {});
                assertThat(empty.inputRows()).isEqualTo(10L);
                assertThat(empty.survivingRows()).isZero();
                assertThat(empty.files()).isEmpty();
                var emptyEffect = IcebergCompactionResult.deleteEffect(IcebergCompactionResult.deleteReference(empty,
                        table.spec()));
                assertThat(emptyEffect.survivingRows()).isZero();
                IcebergCompactionSettlementAccounting.verifyDeleteAware(table, emptyInput, List.of(), emptyEffect,
                        org.apache.iceberg.FileFormat.PARQUET, () -> {});
            }
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
            var partialProof = originalProof.proofs().stream().filter(proof -> proof.data().uri().equals(partial))
                    .findFirst().orElseThrow();
            var retained = IcebergCompactionMaintenance.resolveDeleteCoverage(table, List.of(partialProof),
                    java.util.Set.of(partial), () -> {});
            assertThat(retained.deletes()).hasSize(1).noneMatch(file -> file.location().equals(equality.location()));
            var covered = IcebergCompactionMaintenance.resolveDeleteCoverage(table, originalProof.proofs(),
                    java.util.Set.of(partial, all), () -> {});
            assertThat(covered.deletes()).hasSize(3);
            assertThat(covered.data()).hasSize(2).allMatch(file -> file.dataSequenceNumber() != null
                    && file.fileSequenceNumber() != null);
            var rewrite = table.newRewrite().validateFromSnapshot(snapshot)
                    .dataSequenceNumber(table.currentSnapshot().sequenceNumber());
            covered.data().forEach(rewrite::deleteFile);
            covered.deletes().forEach(rewrite::deleteFile);
            result.files().forEach(rewrite::addFile);
            rewrite.commit();
            table.refresh();
            assertThat(table.currentSnapshot().operation()).isEqualTo(org.apache.iceberg.DataOperations.REPLACE);
            assertThat(table.currentSnapshot().parentId()).isEqualTo(snapshot);
            var values = new ArrayList<Long>();
            try (var scan = table.newScan().planFiles()) {
                for (var task : scan) {
                    assertThat(task.deletes()).isEmpty();
                    IcebergCompactionRows.readExactDeleteEffect(table, task,
                            item -> values.add((Long) item.getField("id")), () -> {});
                }
            }
            assertThat(values).containsExactly(0L, 4L, 6L, 7L, 8L, 9L);
        }
    }

    @Test
    void originalOfficialSdkResultOnlyReplaceRemovesFullyDeletedData() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("compact"));
            Table table = catalog.createTable(TableIdentifier.of("compact", "delete_all"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            String file = appendRows(table);
            table.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(table, file,
                    java.util.stream.LongStream.range(0, 10).boxed().toList())).commit();
            table.refresh();
            long snapshot = table.currentSnapshot().snapshotId();
            var tasks = new ArrayList<org.apache.iceberg.FileScanTask>();
            try (var scan = table.newScan().useSnapshot(snapshot).planFiles()) {
                scan.forEach(tasks::add);
            }
            var limits = new IcebergCompactionDataStage.Limits(8, 8L * 1024 * 1024, 8,
                    8L * 1024 * 1024, 2L * 1024 * 1024);
            try (var stage = new IcebergCompactionDataStage(table, snapshot, tasks, UUID.randomUUID(),
                    limits, () -> {})) {
                var empty = stage.executeDeleteAware(() -> {});
                var effect = IcebergCompactionResult.deleteEffect(IcebergCompactionResult.deleteReference(empty,
                        table.spec()));
                IcebergCompactionSettlementAccounting.verifyDeleteAware(table, tasks, empty.files(), effect,
                        org.apache.iceberg.FileFormat.PARQUET, () -> {});
                assertThat(effect.survivingRows()).isZero();
                assertThat(empty.files()).isEmpty();
            }
            var data = java.util.Set.of(tasks.get(0).file());
            var covered = IcebergCompactionMaintenance.coveredDeletes(table, data,
                    java.util.Set.copyOf(tasks.get(0).deletes()), () -> {});
            assertThat(covered).hasSize(1);
            var rewrite = table.newRewrite().validateFromSnapshot(snapshot)
                    .dataSequenceNumber(table.currentSnapshot().sequenceNumber());
            data.forEach(rewrite::deleteFile);
            covered.forEach(rewrite::deleteFile);
            rewrite.commit();
            table.refresh();
            assertThat(table.currentSnapshot().operation()).isEqualTo(org.apache.iceberg.DataOperations.REPLACE);
            assertThat(table.currentSnapshot().parentId()).isEqualTo(snapshot);
            try (var scan = table.newScan().planFiles()) {
                assertThat(scan).isEmpty();
            }
            try (var history = table.newScan().useSnapshot(snapshot).planFiles()) {
                assertThat(history).hasSize(1);
            }
        }
    }

    private static void exercise(Table table) throws IOException {
        String path = appendRows(table);
        table.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(
                table, path, List.of(1L, 3L, 5L))).commit();
        table.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(
                table, path, List.of(3L, 4L, 5L))).commit();
        table.replaceSortOrder().desc("id").commit();
        table.refresh();
        long original = table.currentSnapshot().snapshotId();

        List<Long> source = new ArrayList<>();
        try (var tasks = table.newScan().useSnapshot(original).planFiles()) {
            var task = tasks.iterator().next();
            assertThat(task.deletes()).hasSize(2);
            var effect = IcebergCompactionRows.readExactDeleteEffect(table, task,
                    row -> source.add((Long) row.getField("id")), () -> {});
            assertThat(effect).isEqualTo(new IcebergCompactionRows.Transfer(10, 6));
        }
        assertThat(source).containsExactly(0L, 2L, 6L, 7L, 8L, 9L);

        var result = IcebergCompactionExecutor.compact(table);
        assertThat(result.filesCompacted()).isOne();
        assertThat(result.filesProduced()).isOne();
        assertThat(result.deleteFilesRemoved()).isEqualTo(2);
        table.refresh();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(original);
        List<Long> output = new ArrayList<>();
        try (var tasks = table.newScan().planFiles()) {
            var task = tasks.iterator().next();
            assertThat(task.deletes()).isEmpty();
            assertThat(task.file().recordCount()).isEqualTo(6);
            assertThat(task.file().sortOrderId()).isEqualTo(table.sortOrder().orderId());
            IcebergCompactionRows.readExactDeleteEffect(table, task,
                    row -> output.add((Long) row.getField("id")), () -> {});
        }
        assertThat(output).containsExactly(9L, 8L, 7L, 6L, 2L, 0L);
        List<Long> historical = new ArrayList<>();
        try (var tasks = table.newScan().useSnapshot(original).planFiles()) {
            for (var task : tasks) {
                IcebergCompactionRows.readExactDeleteEffect(table, task,
                        row -> historical.add((Long) row.getField("id")), () -> {});
            }
        }
        assertThat(historical).isEqualTo(source);
    }

    private static String appendRows(Table table) throws IOException {
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).build();
        try (writer) {
            for (long id = 0; id < 10; id++) {
                var row = GenericRecord.create(SCHEMA);
                row.setField("id", id);
                writer.write(row);
            }
        }
        var file = writer.toDataFile();
        table.newAppend().appendFile(file).commit();
        return file.location();
    }
}
