package org.pangrova.connector.iceberg.write;

import org.pangrova.connector.iceberg.IcebergIndexTestSessions;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.iceberg.handle.IcebergTableIdentity;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration tests for {@link IcebergCompactionExecutor}.
 * Validates that compaction materializes deletion vectors (DVs) into
 * new clean data files, removing all DV files from the table.
 *
 * <p>Uses real HadoopCatalog on local filesystem (no mocks per pangrova-rules §12).</p>
 */
class IcebergCompactionExecutorTest {

    @TempDir
    Path warehouse;

    private Catalog catalog;

    private static final String CATALOG_NAME = "compact_test_catalog";
    private static final String NAMESPACE = "compact_db";

    private static final Schema TEST_SCHEMA = new Schema(
            Types.NestedField.optional(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));

    @BeforeEach
    void setUp() {
        HadoopTestGuard.assumeHadoopCompatible();
        catalog = buildHadoopCatalog();
        createNamespace();
    }

    @Test
    void compactionPlanPreservesSeparateLogicalAndPhysicalTableIdentities() {
        Table table = createTable("identity_plan", "2");
        writeDataFile(table, 3);
        writeDataFile(table, 3);
        table.refresh();
        var metadata = ((HasTableOperations) table).operations().current();
        var physical = IcebergTableIdentity.of(metadata);
        var source = IcebergTableIdentity.currentVersion(metadata);
        var logical = UUID.randomUUID();
        assertThat(logical.toString()).isNotEqualTo(physical.formatTableUuid());
        var run = new ConnectorMaintenanceRun(logical, UUID.randomUUID(), "leader", 1, source.token());
        var limits = new IcebergCompactionDataStage.Limits(16, 16_000_000, 8, 16_000_000, 1_000_000);
        var window = new IcebergCompactionGroupPlanner.Window(4, 16, 1_000_000);
        var budget = new CompactionPlan.Budget(4, 1_000_000, 16, 16_000_000, 16_000_000, 8, 16_000_000);
        var maintenance = new IcebergCompactionMaintenance(() -> table, limits, window, () -> {});
        var plan = maintenance.plan(run, physical, budget, () -> {});

        assertThat(plan.run().tableId()).isEqualTo(logical);
        assertThat(plan.identity().tableId()).isEqualTo(logical);
        assertThat(plan.table()).isEqualTo(physical);
        assertThat(plan.source()).isEqualTo(source);
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(metadata.currentSnapshot().snapshotId());
    }

    @Test
    void publishesMultipleStagedPagesThroughTheSettlementSource() throws Exception {
        var id = TableIdentifier.of(NAMESPACE, "paged_compaction_publication");
        var table = catalog.createTable(id, TEST_SCHEMA,
                PartitionSpec.builderFor(TEST_SCHEMA).identity("name").build(), Map.of("format-version", "2"));
        writePartitionFile(table, "blue", 1);
        writePartitionFile(table, "blue", 2);
        writePartitionFile(table, "red", 3);
        writePartitionFile(table, "red", 4);
        var before = table.currentSnapshot();
        var metadata = ((HasTableOperations) table).operations().current();
        var physical = IcebergTableIdentity.of(metadata);
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                IcebergTableIdentity.currentVersion(metadata).token());
        long bytes = 4L * 1024 * 1024;
        var limits = new IcebergCompactionDataStage.Limits(2, bytes, 1, bytes, bytes / 2);
        var window = new IcebergCompactionGroupPlanner.Window(4, 8, 1_000_000);
        var maintenance = new IcebergCompactionMaintenance(() -> table, limits, window, () -> {});
        var plan = maintenance.plan(run, physical,
                new CompactionPlan.Budget(1, 1_000_000, 2, bytes, bytes, 1, bytes), () -> {});
        var first = maintenance.nextPage(CompactionPlanPage.Cursor.start(plan), () -> {});
        var second = maintenance.nextPage(first.next().orElseThrow(), () -> {});
        assertThat(first.groups()).hasSize(1);
        assertThat(second.groups()).hasSize(1);
        assertThat(second.next()).isEmpty();

        var settlements = new ArrayList<CompactionMaintenance.Settlement>();
        for (var page : List.of(first, second)) {
            var attempt = new CompactionStage.Attempt(plan, page.groups().get(0), UUID.randomUUID());
            var receipt = maintenance.stage(attempt, () -> {});
            assertThat(receipt.outputFiles()).isEqualTo(1);
            settlements.add(new CompactionMaintenance.Settlement(page,
                    page.verifyStaged(List.of(attempt), List.of(receipt))));
        }
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(before.snapshotId());

        // This direct local-SDK test qualifies publication, not independent Worker drainage.
        var result = maintenance.publish(plan, settlements::forEach, () -> {});
        table.refresh();
        assertThat(result).isEqualTo(new CompactionMaintenance.Publication(4, 2, false));
        assertThat(table.currentSnapshot().parentId()).isEqualTo(before.snapshotId());
        assertThat(table.currentSnapshot().summary().get(IcebergCompactionExecutor.COMPACTION_RUN))
                .isEqualTo(run.runId().toString());
        assertThat(readAllRows(table)).extracting(row -> row.getField("id"))
                .containsExactlyInAnyOrder(1L, 2L, 3L, 4L);
        try (var files = table.newScan().useSnapshot(before.snapshotId()).planFiles()) {
            assertThat(files).hasSize(4);
        }
        try (var files = table.newScan().planFiles()) {
            assertThat(files).hasSize(2);
        }
        long published = table.currentSnapshot().snapshotId();
        assertThat(maintenance.publish(plan, settlements::forEach, () -> {}))
                .isEqualTo(new CompactionMaintenance.Publication(4, 2, true));
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(published);
    }

    @Test
    void reclusterSortsAcrossFilesAndRecordsOnePublication() {
        Table table = createTable("recluster_linear", "2");
        writeDataFile(table, 3);
        writeDataFile(table, 3);
        table.replaceSortOrder().asc("id", NullOrder.NULLS_LAST).commit();
        table.refresh();
        var prior = table.currentSnapshot().snapshotId();
        UUID runId = UUID.randomUUID();

        UUID attempt = UUID.randomUUID();
        var staged = IcebergCompactionExecutor.stageRecluster(table, table.sortOrder(), attempt,
                rows -> IcebergCompactionExecutor.sortBySortOrder(rows, table.sortOrder(), table.schema()), () -> {});
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(prior);
        assertThatThrownBy(() -> IcebergCompactionExecutor.publishRecluster(
                table, table.sortOrder(), runId, "test-order", UUID.randomUUID(), staged))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(IcebergCompactionExecutor.publishRecluster(
                table, table.sortOrder(), runId, "test-order", attempt, staged)).isTrue();

        table.refresh();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(prior);
        assertThat(table.currentSnapshot().summary().get(IcebergCompactionExecutor.RECLUSTER_RUN))
                .isEqualTo(runId.toString());
        assertThat(readAllRows(table)).extracting(row -> row.getField("id")).containsExactly(0L, 0L, 1L, 1L, 2L, 2L);
        try (var files = table.newScan().planFiles()) {
            assertThat(files).singleElement().satisfies(task ->
                    assertThat(task.file().sortOrderId()).isEqualTo(table.sortOrder().orderId()));
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    @Test
    void scopedStageAndPublicationPreserveOtherPartitionAndRejectMixedReceipts() throws Exception {
        var id = TableIdentifier.of(NAMESPACE, "partition_scope");
        var table = catalog.createTable(id, TEST_SCHEMA, PartitionSpec.builderFor(TEST_SCHEMA).identity("name").build(),
                Map.of("format-version", "2"));
        writePartitionFile(table, "blue", 4);
        writePartitionFile(table, "blue", 3);
        writePartitionFile(table, "red", 1);
        long before = table.currentSnapshot().snapshotId();
        table.replaceSortOrder().asc("id", NullOrder.NULLS_LAST).commit();
        var blue = org.apache.iceberg.expressions.Expressions.equal("name", "blue");
        var red = org.apache.iceberg.expressions.Expressions.equal("name", "red");
        var externalCatalog = buildHadoopCatalog();
        try {
            var worker = externalCatalog.loadTable(id);
            UUID attempt = UUID.randomUUID();
            var selected = IcebergCompactionExecutor.stageRecluster(worker, worker.sortOrder(), attempt,
                    rows -> IcebergCompactionExecutor.sortBySortOrder(rows, worker.sortOrder(), worker.schema()),
                    () -> {}, blue);
            var outside = IcebergCompactionExecutor.stageRecluster(worker, worker.sortOrder(), attempt,
                    ignored -> {}, () -> {}, red);
            assertThat(selected).hasSize(1);
            String other;
            try (var files = table.newScan().filter(red).planFiles()) {
                other = files.iterator().next().file().path().toString();
            }
            assertThatThrownBy(() -> IcebergCompactionExecutor.publishRecluster(table, table.sortOrder(),
                    UUID.randomUUID(), "order", attempt, outside, blue)).hasMessageContaining("partition row count");
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(before);
            assertThat(IcebergCompactionExecutor.publishRecluster(table, table.sortOrder(),
                    UUID.randomUUID(), "order", attempt, selected, blue)).isTrue();
            assertThat(readAllRows(table)).extracting(row -> row.getField("id")).containsExactlyInAnyOrder(4L, 3L, 1L);
            try (var files = table.newScan().filter(red).planFiles()) {
                assertThat(files).singleElement().satisfies(task -> assertThat(task.file().path().toString())
                        .isEqualTo(other));
            }
            try (var files = table.newScan().useSnapshot(before).planFiles()) {
                assertThat(files).hasSize(3);
            }
            var absent = org.apache.iceberg.expressions.Expressions.equal("name", "absent");
            assertThat(IcebergCompactionExecutor.publishRecluster(table, table.sortOrder(),
                    UUID.randomUUID(), "order", attempt, List.of(), absent)).isFalse();
        } finally {
            ((AutoCloseable) externalCatalog).close();
        }
    }

    @Test
    void stagesOnePlainGroupWithoutPublishingAndSeparatelyCommitsExactOutput() throws Exception {
        var id = TableIdentifier.of(NAMESPACE, "plain_group_stage");
        var table = catalog.createTable(id, TEST_SCHEMA, PartitionSpec.builderFor(TEST_SCHEMA).identity("name").build(),
                Map.of("format-version", "2"));
        writePartitionFile(table, "blue", 4);
        writePartitionFile(table, "blue", 3);
        writePartitionFile(table, "red", 1);
        long snapshot = table.currentSnapshot().snapshotId();
        long sequence = table.currentSnapshot().sequenceNumber();
        List<FileScanTask> input = new ArrayList<>();
        var blue = org.apache.iceberg.expressions.Expressions.equal("name", "blue");
        try (var tasks = table.newScan().useSnapshot(snapshot).filter(blue).planFiles()) {
            tasks.forEach(input::add);
        }
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var unusedDiscard = new java.util.concurrent.atomic.AtomicBoolean();
        UUID attempt = UUID.randomUUID();
        var limits = new IcebergCompactionDataStage.Limits(2, 4L * 1024 * 1024,
                1, 4L * 1024 * 1024, 2L * 1024 * 1024);
        // The actual official SDK tasks cross the immutable format-local metadata boundary.
        var encoded = IcebergCompactionGroupCodec.encode(table, snapshot, input, limits);
        var decoded = IcebergCompactionGroupCodec.decode(table, snapshot, encoded.bytes(), encoded.sha256(), limits);
        assertThat(decoded).extracting(task -> task.file().location())
                .containsExactlyInAnyOrderElementsOf(input.stream().map(task -> task.file().location()).toList());
        var second = IcebergCompactionGroupCodec.encode(table, snapshot, decoded, limits);
        assertThat(second.sha256()).isEqualTo(encoded.sha256());
        assertThat(second.bytes()).isEqualTo(encoded.bytes());
        IcebergCompactionDataStage.Result result;
        var workers = Executors.newFixedThreadPool(2);
        var started = new CountDownLatch(1);
        var requestedClose = new CountDownLatch(1);
        try (var stage = new IcebergCompactionDataStage(table, snapshot, decoded, attempt, limits,
                () -> unusedDiscard.set(true))) {
            var work = workers.submit(() -> stage.execute(() -> {
                if (attempts.incrementAndGet() == 1) {
                    started.countDown();
                    awaitOwner(requestedClose);
                }
            }));
            assertThat(started.await(30, TimeUnit.SECONDS)).isTrue();
            var close = workers.submit(() -> {
                requestedClose.countDown();
                stage.close();
                return null;
            });
            result = work.get(30, TimeUnit.SECONDS);
            close.get(30, TimeUnit.SECONDS);
        } finally {
            requestedClose.countDown();
            workers.shutdownNow();
            assertThat(workers.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(attempts.get()).isGreaterThan(3);
        assertThat(unusedDiscard).isFalse();
        assertThat(result.inputRows()).isEqualTo(2L);
        assertThat(result.files()).singleElement().satisfies(file -> {
            assertThat(file.path().toString()).contains("/data/compact-" + attempt + "-");
            assertThat(file.recordCount()).isEqualTo(2L);
            assertThat(table.io().newInputFile(file.path().toString()).getLength()).isEqualTo(file.fileSizeInBytes());
        });
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
        assertThat(readAllRows(table)).extracting(row -> row.getField("id")).containsExactlyInAnyOrder(4L, 3L, 1L);
        var oldFiles = input.stream().map(FileScanTask::file).collect(java.util.stream.Collectors.toSet());
        table.newRewrite().validateFromSnapshot(snapshot).dataSequenceNumber(sequence)
                .rewriteFiles(oldFiles, new java.util.HashSet<>(result.files())).commit();
        table.refresh();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(snapshot);
        assertThat(readAllRows(table)).extracting(row -> row.getField("id")).containsExactlyInAnyOrder(4L, 3L, 1L);
        try (var files = table.newScan().useSnapshot(snapshot).planFiles()) {
            assertThat(files).hasSize(3);
        }
        try (var files = table.newScan().planFiles()) {
            assertThat(files).hasSize(2);
        }
    }

    private static void awaitOwner(CountDownLatch requested) {
        try {
            if (!requested.await(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Ordinary SDK joined owner did not request close");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Ordinary SDK owner interrupted", interrupted);
        }
    }

    private static void writePartitionFile(Table table, String name, long id) throws IOException {
        var partition = new org.apache.iceberg.PartitionKey(table.spec(), table.schema());
        var row = GenericRecord.create(table.schema());
        row.setField("id", id);
        row.setField("name", name);
        partition.partition(row);
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).withPartition(partition).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    @Test
    void compactTableWithDeletionVectorsMaterializesDvsIntoCleanDataFiles() {
        Table table = createV3Table("dv_compact_test");
        writeDataFile(table, 20);

        // Create DV: delete rows at positions 1, 5, 10, 15
        String dataFilePath = findDataFilePath(table);
        List<DeleteFile> dvFiles = IcebergDeleteWriter.buildDeletionVectorFile(
                table, dataFilePath, List.of(1L, 5L, 10L, 15L));
        commitDeletes(table, dvFiles);

        // Verify DV exists before compaction
        assertThat(countDeleteFiles(table)).isGreaterThan(0);

        // Run compaction
        long originalBytes = totalDataFileBytes(table);
        var summary = IcebergCompactionExecutor.compact(table);

        // Verify compaction results
        assertThat(summary.filesCompacted()).isEqualTo(1);
        assertThat(summary.filesProduced()).isEqualTo(1);
        assertThat(summary.bytesRewritten()).isEqualTo(originalBytes);
        assertThat(summary.bytesSaved()).isEqualTo(originalBytes - totalDataFileBytes(table));
        assertThat(summary.deleteFilesRemoved()).isGreaterThan(0);

        // Verify no delete files remain after compaction
        table.refresh();
        assertThat(countDeleteFiles(table)).isZero();

        // Verify data correctness: 20 original - 4 deleted = 16 surviving
        List<Record> rows = readAllRows(table);
        assertThat(rows).hasSize(16);

        // Verify deleted rows are not present
        List<Long> ids = rows.stream()
                .map(r -> (Long) r.getField("id"))
                .sorted()
                .toList();
        assertThat(ids).doesNotContain(1L, 5L, 10L, 15L);

        // Verify surviving rows are correct
        assertThat(ids).contains(0L, 2L, 3L, 4L, 6L, 7L, 8L, 9L,
                11L, 12L, 13L, 14L, 16L, 17L, 18L, 19L);
    }

    @Test
    void compactTableWithPositionDeletesMaterializesIntoCleanDataFiles() {
        // Position deletes are a v2 feature; DVs are v3
        Table table = createTable("pos_delete_compact_test", "2");
        writeDataFile(table, 10);

        String dataFilePath = findDataFilePath(table);
        DeleteFile posDeleteFile = IcebergDeleteWriter.buildPositionDeleteFile(
                table, dataFilePath, List.of(2L, 4L, 6L));
        commitDeletes(table, List.of(posDeleteFile));

        assertThat(countDeleteFiles(table)).isGreaterThan(0);

        List<Long> exactIds = new ArrayList<>();
        try (var tasks = table.newScan().planFiles()) {
            for (var task : tasks) {
                IcebergLogicalParquetReader.forEachWholeFile(table, task,
                        row -> exactIds.add((Long) row.getField("id")));
            }
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
        assertThat(exactIds).containsExactly(0L, 1L, 3L, 5L, 7L, 8L, 9L);


        var summary = IcebergCompactionExecutor.compact(table);

        assertThat(summary.filesCompacted()).isEqualTo(1);
        assertThat(summary.filesProduced()).isEqualTo(1);

        table.refresh();
        assertThat(countDeleteFiles(table)).isZero();

        List<Record> rows = readAllRows(table);
        assertThat(rows).hasSize(7);

        List<Long> ids = rows.stream()
                .map(r -> (Long) r.getField("id"))
                .sorted()
                .toList();
        assertThat(ids).containsExactly(0L, 1L, 3L, 5L, 7L, 8L, 9L);
    }

    @Test
    void sparsePositionDeletesTransferChecksPhysicalBlocksAndExactSurvivingRows() throws IOException {
        Table table = createTable("sparse_position_delete_transfer", "2");
        int physicalRows = 8_193;
        writeDataFile(table, physicalRows);
        String originalFile = findDataFilePath(table);
        var positions = LongStream.range(0, physicalRows).filter(position -> position != 1 && position != 8_191)
                .boxed().toList();
        commitDeletes(table, List.of(IcebergDeleteWriter.buildPositionDeleteFile(table, originalFile, positions)));
        table.refresh();
        long originalSnapshot = table.currentSnapshot().snapshotId();

        var checkpoints = new AtomicInteger();
        try (var tasks = table.newScan().useSnapshot(originalSnapshot).planFiles()) {
            var iterator = tasks.iterator();
            var task = iterator.next();
            assertThat(iterator.hasNext()).isFalse();
            try (var output = new IcebergRollingDataFiles(table, table.schema(), table.spec(), task.file().partition(),
                    1024L * 1024, SortOrder.unsorted(), table.location() + "/data/row-transfer-",
                    FileFormat.PARQUET)) {
                var transfer = IcebergCompactionRows.transfer(table, task,
                        IcebergCompactionExecutor.deletedPositions(table, task), output, checkpoints::incrementAndGet);
                assertThat(transfer).isEqualTo(new IcebergCompactionRows.Transfer(physicalRows, 2));
                var files = output.finish();
                IcebergCompactionRows.requireFinalizedRows(files, transfer.survivingRows());
                assertThat(files).singleElement().satisfies(file -> {
                    assertThat(file.recordCount()).isEqualTo(2);
                    assertThat(table.io().newInputFile(file.path().toString()).getLength())
                            .isEqualTo(file.fileSizeInBytes());
                });
            }
        }
        // Checkpoint cadence follows physical rows. This sparse delete has
        // long stretches without any survivor.
        assertThat(checkpoints).hasValue(5);
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(originalSnapshot);

        var summary = IcebergCompactionExecutor.compact(table);
        assertThat(summary.filesCompacted()).isEqualTo(1);
        assertThat(summary.filesProduced()).isEqualTo(1);
        table.refresh();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(originalSnapshot);
        assertThat(countDeleteFiles(table)).isZero();
        assertThat(readAllRows(table)).extracting(row -> row.getField("id"))
                .containsExactly(1L, 8_191L);
    }

    @Test
    void positionDeleteRemainsAttachedWhenADataPredicateIsPushedDown() throws IOException {
        Table table = createTable("pos_delete_predicate", "2");
        writeDataFile(table, 3);
        DeleteFile deleteFile = IcebergDeleteWriter.buildPositionDeleteFile(
                table, findDataFilePath(table), List.of(1L));
        commitDeletes(table, List.of(deleteFile));
        table.refresh();

        try (var tasks = table.newScan().filter(org.apache.iceberg.expressions.Expressions.equal("id", 1L))
                .planFiles()) {
            assertThat(tasks).singleElement().satisfies(task -> assertThat(task.deletes())
                    .extracting(file -> file.path().toString()).containsExactly(deleteFile.path().toString()));
        }
    }

    @Test
    void rejectsConcurrentDeleteCommittedAfterRewritePlanning() {
        Table table = createTable("compaction_racing_delete", "2");
        writeDataFile(table, 10);
        String originalFile = findDataFilePath(table);
        commitDeletes(table, List.of(
                IcebergDeleteWriter.buildPositionDeleteFile(table, originalFile, List.of(1L))));
        var operations = ((HasTableOperations) table).operations();
        Table compactionTable = new BaseTable(operations, table.name()) {
            @Override
            public RewriteFiles newRewrite() {
                commitDeletes(table, List.of(
                        IcebergDeleteWriter.buildPositionDeleteFile(table, originalFile, List.of(3L))));
                refresh();
                return super.newRewrite();
            }
        };

        assertThatThrownBy(() -> IcebergCompactionExecutor.compact(compactionTable))
                .isInstanceOf(ValidationException.class);
        assertThat(findAllDataFilePaths(table)).containsExactly(originalFile);
        assertThat(countDeleteFiles(table)).isEqualTo(2);
    }

    @Test
    void compactManySmallFilesWithoutDeletesMergesIntoOneTargetSizedFile() {
        Table table = createV3Table("small_files_merge_test");
        for (int file = 0; file < 6; file++) {
            writeDataFile(table, 5);
        }
        table.refresh();
        assertThat(findAllDataFilePaths(table)).hasSize(6);

        var summary = IcebergCompactionExecutor.compact(table);

        assertThat(summary.filesCompacted()).isEqualTo(6);
        assertThat(summary.filesProduced()).isEqualTo(1);
        assertThat(summary.deleteFilesRemoved()).isZero();

        table.refresh();
        assertThat(findAllDataFilePaths(table)).hasSize(1);
        assertThat(readAllRows(table)).hasSize(30);
    }

    @Test
    void compactPlainPartitionedFilesPreservesRowsAndStartingSequence() throws IOException {
        var table = catalog.createTable(TableIdentifier.of(NAMESPACE, "plain_streamed_partitions"), TEST_SCHEMA,
                PartitionSpec.builderFor(TEST_SCHEMA).identity("name").build(), Map.of("format-version", "2"));
        for (String region : List.of("east", "west")) {
            for (long id = 0; id < 6; id++) {
                writePartitionFile(table, region, id);
            }
        }
        table.refresh();
        var parent = table.currentSnapshot();
        UUID runId = UUID.randomUUID();
        var summary = IcebergCompactionExecutor.compact(table,
                IcebergCompactionExecutor.DEFAULT_TARGET_FILE_SIZE_BYTES, runId);
        assertThat(summary.filesCompacted()).isEqualTo(12);
        assertThat(summary.filesProduced()).isEqualTo(2);
        assertThat(summary.deleteFilesRemoved()).isZero();
        table.refresh();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(parent.snapshotId());
        assertThat(table.currentSnapshot().summary().get(IcebergCompactionExecutor.COMPACTION_RUN))
                .isEqualTo(runId.toString());
        try (var files = table.newScan().planFiles()) {
            assertThat(files).hasSize(2).allSatisfy(task -> {
                assertThat(task.file().recordCount()).isEqualTo(6);
                assertThat(task.file().dataSequenceNumber()).isEqualTo(parent.sequenceNumber());
                assertThat(task.file().fileSequenceNumber()).isEqualTo(table.currentSnapshot().sequenceNumber());
            });
        }
        var actual = readAllRows(table).stream().map(row -> row.getField("name") + ":" + row.getField("id")).toList();
        assertThat(actual).containsExactlyInAnyOrder("east:0", "east:1", "east:2", "east:3", "east:4", "east:5",
                "west:0", "west:1", "west:2", "west:3", "west:4", "west:5");
    }

    @Test
    void physicalCompactionAndExpirationPreserveEachExactIndexHold() throws IOException {
        String name = "pinned_physical_compaction";
        Table table = createV3Table(name);
        for (int file = 0; file < 5; file++) writeDataFile(table, 2);
        table.refresh();
        long oldSnapshot = table.currentSnapshot().snapshotId();
        String oldToken = Long.toString(oldSnapshot);
        List<String> oldFiles = findAllDataFilePaths(table);
        assertThat(oldFiles).hasSize(5);
        var first = new SnapshotPinOwner("index-one", 0, "attempt-one");
        var second = new SnapshotPinOwner("index-two", 0, "attempt-two");
        var replacement = new SnapshotPinOwner("index-one", 1, "attempt-three");
        var metadata = new IcebergMetadata(catalog, CATALOG_NAME);
        var pins = metadata
                .getScopedIndexSupport(IcebergIndexTestSessions.scoped(CATALOG_NAME, NAMESPACE))
                .orElseThrow().getSnapshotPinProvider().orElseThrow();
        pins.pinSnapshot(CATALOG_NAME, NAMESPACE, name, oldToken, first);
        pins.pinSnapshot(CATALOG_NAME, NAMESPACE, name, oldToken, second);

        writeDataFile(table, 3);
        var compacted = IcebergCompactionExecutor.compact(table);
        assertThat(compacted.filesCompacted()).isEqualTo(6);
        assertThat(compacted.filesProduced()).isEqualTo(1);
        table.refresh();
        long currentSnapshot = table.currentSnapshot().snapshotId();
        String currentToken = Long.toString(currentSnapshot);
        assertThat(currentSnapshot).isNotEqualTo(oldSnapshot);
        assertThat(findAllDataFilePaths(table)).hasSize(1).doesNotContainAnyElementsOf(oldFiles);
        pins.pinSnapshot(CATALOG_NAME, NAMESPACE, name, currentToken, replacement);

        table.expireSnapshots().expireOlderThan(System.currentTimeMillis() + 1_000)
                .retainLast(1).cleanExpiredFiles(true).commit();
        table.refresh();
        var reopenedCatalog = buildHadoopCatalog();
        try {
            var reopened = new IcebergMetadata(reopenedCatalog, CATALOG_NAME);
            var reopenedPins = reopened
                    .getScopedIndexSupport(IcebergIndexTestSessions.scoped(CATALOG_NAME, NAMESPACE))
                    .orElseThrow().getSnapshotPinProvider().orElseThrow();
            reopenedPins.validateSnapshotPin(CATALOG_NAME, NAMESPACE, name, oldToken, first);
            reopenedPins.validateSnapshotPin(CATALOG_NAME, NAMESPACE, name, oldToken, second);
            assertThat(readRowsAtSnapshot(table, oldSnapshot)).extracting(row -> row.getField("id"))
                    .containsExactlyInAnyOrder(0L, 1L, 0L, 1L, 0L, 1L, 0L, 1L, 0L, 1L);
            assertThat(readRowsAtSnapshot(table, currentSnapshot)).hasSize(13);
            assertThat(oldFiles).allMatch(path -> table.io().newInputFile(path).exists());

            reopenedPins.unpinSnapshot(CATALOG_NAME, NAMESPACE, name, oldToken, first);
            table.expireSnapshots().expireOlderThan(System.currentTimeMillis() + 1_000)
                    .retainLast(1).cleanExpiredFiles(true).commit();
            table.refresh();
            reopenedPins.validateSnapshotPin(CATALOG_NAME, NAMESPACE, name, oldToken, second);
            assertThat(readRowsAtSnapshot(table, oldSnapshot)).hasSize(10);
            reopenedPins.unpinSnapshot(CATALOG_NAME, NAMESPACE, name, oldToken, second);
            table.expireSnapshots().expireSnapshotId(oldSnapshot).cleanExpiredFiles(true).commit();
            table.refresh();
            assertThat(table.snapshot(oldSnapshot)).isNull();
            assertThat(oldFiles).noneMatch(path -> table.io().newInputFile(path).exists());
            reopenedPins.validateSnapshotPin(CATALOG_NAME, NAMESPACE, name, currentToken, replacement);
            assertThat(readRowsAtSnapshot(table, currentSnapshot)).hasSize(13);
        } finally {
            if (reopenedCatalog instanceof AutoCloseable closeable) {
                try {
                    closeable.close();
                } catch (Exception e) {
                    throw new IOException(e);
                }
            }
        }
    }

    @Test
    void compactTableWithNoDeletesSkipsCompaction() {
        Table table = createV3Table("no_deletes_test");
        writeDataFile(table, 5);

        var summary = IcebergCompactionExecutor.compact(table);

        assertThat(summary.filesCompacted()).isZero();
        assertThat(summary.filesProduced()).isZero();
        assertThat(summary.bytesRewritten()).isZero();
        assertThat(summary.bytesSaved()).isZero();
        assertThat(summary.deleteFilesRemoved()).isZero();

        // Data unchanged
        List<Record> rows = readAllRows(table);
        assertThat(rows).hasSize(5);
    }

    @Test
    void compactMultipleDvsOnSameFileMergesAndMaterializes() {
        Table table = createV3Table("multi_dv_compact_test");
        writeDataFile(table, 20);

        String dataFilePath = findDataFilePath(table);

        // First DV: delete positions 0, 2
        List<DeleteFile> dv1 = IcebergDeleteWriter.buildDeletionVectorFile(
                table, dataFilePath, List.of(0L, 2L));
        commitDeletes(table, dv1);

        // Second DV: merge with first, delete positions 0, 2, 4, 6
        table.refresh();
        List<DeleteFile> mergedDv = IcebergDeleteWriter.mergeDeletionVectors(
                table, dataFilePath,
                List.of(List.of(0L, 2L), List.of(4L, 6L)));

        // Replace old DV with merged DV
        var rewrite = table.newRewrite();
        rewrite.rewriteFiles(
                java.util.Set.of(),
                java.util.Set.copyOf(dv1),
                java.util.Set.of(),
                java.util.Set.copyOf(mergedDv));
        rewrite.commit();

        // Compact
        var summary = IcebergCompactionExecutor.compact(table);

        assertThat(summary.filesCompacted()).isEqualTo(1);
        assertThat(summary.filesProduced()).isEqualTo(1);

        table.refresh();
        assertThat(countDeleteFiles(table)).isZero();

        List<Record> rows = readAllRows(table);
        assertThat(rows).hasSize(16); // 20 - 4 deleted

        List<Long> ids = rows.stream()
                .map(r -> (Long) r.getField("id"))
                .sorted()
                .toList();
        assertThat(ids).doesNotContain(0L, 2L, 4L, 6L);
    }

    @Test
    void compactAllRowsDeletedProducesNoNewDataFile() {
        Table table = createV3Table("all_deleted_test");
        writeDataFile(table, 3);

        String dataFilePath = findDataFilePath(table);
        List<DeleteFile> dvFiles = IcebergDeleteWriter.buildDeletionVectorFile(
                table, dataFilePath, List.of(0L, 1L, 2L));
        commitDeletes(table, dvFiles);

        var summary = IcebergCompactionExecutor.compact(table);

        assertThat(summary.filesCompacted()).isEqualTo(1);
        assertThat(summary.filesProduced()).isZero();

        table.refresh();
        assertThat(countDeleteFiles(table)).isZero();

        List<Record> rows = readAllRows(table);
        assertThat(rows).isEmpty();
    }

    @Test
    void explicitFileSizeTargetControlsRewritePlanningAndOutput() throws IOException {
        Table table = createV3Table("planning_file_size");
        for (int i = 0; i < 6; i++) {
            writeDataFile(table, 8);
        }
        long target;
        try (var tasks = table.newScan().planFiles()) {
            target = tasks.iterator().next().file().fileSizeInBytes();
        }
        long original = table.currentSnapshot().snapshotId();
        var unchanged = IcebergCompactionExecutor.compact(table, target);
        assertThat(unchanged.filesCompacted()).isZero();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(original);

        table.updateProperties().set(org.apache.iceberg.TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
                Long.toString(target)).commit();
        assertThat(IcebergCompactionExecutor.requiresRewrite(table)).isFalse();
        assertThat(IcebergCompactionExecutor.compact(table).filesCompacted()).isZero();

        var combined = IcebergCompactionExecutor.compact(table, 32 * target);
        assertThat(combined.filesCompacted()).isEqualTo(6);
        assertThat(combined.filesProduced()).isOne();
        assertThat(readAllRows(table)).hasSize(48);
    }

    @Test
    void compactReadsOnlyTheDeletionVectorForEachFileInASharedPuffin() throws IOException {
        Table table = createV3Table("shared_puffin_compact");
        writeDataFile(table, 4);
        writeDataFile(table, 4);
        var paths = findAllDataFilePaths(table);
        var factory = org.apache.iceberg.io.OutputFileFactory.builderFor(table, 0, 0)
                .format(org.apache.iceberg.FileFormat.PUFFIN).build();
        var writer = new org.apache.iceberg.deletes.BaseDVFileWriter(factory, ignored -> null);
        try (writer) {
            writer.delete(paths.get(0), 0L, table.spec(), null);
            writer.delete(paths.get(1), 3L, table.spec(), null);
        }
        var vectors = writer.result().deleteFiles();
        assertThat(vectors).hasSize(2);
        assertThat(vectors.get(0).location()).isEqualTo(vectors.get(1).location());
        assertThat(vectors.get(0).contentOffset()).isNotEqualTo(vectors.get(1).contentOffset());
        commitDeletes(table, vectors);
        long parent = table.currentSnapshot().snapshotId();

        var summary = IcebergCompactionExecutor.compact(table);
        assertThat(summary.filesCompacted()).isEqualTo(2);
        assertThat(summary.deleteFilesRemoved()).isEqualTo(2);
        assertThat(table.currentSnapshot().parentId()).isEqualTo(parent);
        assertThat(readAllRows(table)).extracting(row -> row.getField("id"))
                .containsExactlyInAnyOrder(0L, 1L, 1L, 2L, 2L, 3L);
        assertThat(countDeleteFiles(table)).isZero();
    }

    @Test
    void compactMultipleDataFilesWithDvsCompactsAllAndTracksMetrics() {
        Table table = createV3Table("multi_file_dv_compact_test");

        // Write two separate data files
        writeDataFile(table, 10); // file 1: rows 0-9
        writeDataFile(table, 10); // file 2: rows 0-9

        // Get both data file paths
        table.refresh();
        List<String> dataFilePaths = findAllDataFilePaths(table);
        assertThat(dataFilePaths).hasSize(2);

        // Create DVs on both files
        List<DeleteFile> dv1 = IcebergDeleteWriter.buildDeletionVectorFile(
                table, dataFilePaths.get(0), List.of(0L, 1L, 2L));
        commitDeletes(table, dv1);

        List<DeleteFile> dv2 = IcebergDeleteWriter.buildDeletionVectorFile(
                table, dataFilePaths.get(1), List.of(3L, 4L, 5L, 6L));
        commitDeletes(table, dv2);

        assertThat(countDeleteFiles(table)).isEqualTo(2);

        // Run compaction
        long originalBytes = totalDataFileBytes(table);
        var parent = table.currentSnapshot();
        var summary = IcebergCompactionExecutor.compact(table);

        // Verify metrics: bin-pack merges both tiny files into one target-sized
        // output, so two inputs still produce a single file.
        assertThat(summary.filesCompacted()).isEqualTo(2);
        assertThat(summary.filesProduced()).isEqualTo(1);
        assertThat(summary.bytesRewritten()).isEqualTo(originalBytes);
        assertThat(summary.bytesSaved()).isEqualTo(originalBytes - totalDataFileBytes(table));
        assertThat(summary.deleteFilesRemoved()).isEqualTo(2);

        // Verify no delete files remain
        table.refresh();
        assertThat(countDeleteFiles(table)).isZero();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(parent.snapshotId());
        assertThat(table.currentSnapshot().sequenceNumber()).isEqualTo(parent.sequenceNumber() + 1);
        try (var files = table.newScan().planFiles()) {
            assertThat(files).allSatisfy(task -> assertThat(task.file().dataSequenceNumber())
                    .isEqualTo(parent.sequenceNumber()));
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }

        // Verify data correctness: file1 lost 3 rows, file2 lost 4 rows
        List<Record> rows = readAllRows(table);
        assertThat(rows).hasSize(13); // (10 - 3) + (10 - 4) = 13
    }

    // -- helpers --

    private Catalog buildHadoopCatalog() {
        Map<String, String> props = Map.of(
                "type", "hadoop",
                "warehouse", warehouse.toString());
        return org.apache.iceberg.CatalogUtil.buildIcebergCatalog(
                CATALOG_NAME, props, new org.apache.hadoop.conf.Configuration());
    }

    private void createNamespace() {
        if (catalog instanceof SupportsNamespaces nsCatalog) {
            nsCatalog.createNamespace(Namespace.of(NAMESPACE));
        }
    }

    private Table createV3Table(String tableName) {
        return createTable(tableName, "3");
    }

    private Table createTable(String tableName, String formatVersion) {
        TableIdentifier tableId = TableIdentifier.of(NAMESPACE, tableName);
        return catalog.createTable(tableId, TEST_SCHEMA,
                PartitionSpec.unpartitioned(),
                Map.of("format-version", formatVersion));
    }

    private void writeDataFile(Table table, int rowCount) {
        String path = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
        OutputFile outputFile = table.io().newOutputFile(path);

        try {
            DataWriter<Record> writer = Parquet.writeData(outputFile)
                    .schema(table.schema())
                    .createWriterFunc(GenericParquetWriter::create)
                    .overwrite()
                    .withSpec(PartitionSpec.unpartitioned())
                    .build();

            for (int i = 0; i < rowCount; i++) {
                GenericRecord record = GenericRecord.create(table.schema());
                record.setField("id", (long) i);
                record.setField("name", "row_" + i);
                writer.write(record);
            }
            writer.close();
            table.newAppend().appendFile(writer.toDataFile()).commit();
        } catch (IOException e) {
            throw new java.io.UncheckedIOException("Failed to write data file", e);
        }
    }

    private String findDataFilePath(Table table) {
        table.refresh();
        List<FileScanTask> tasks = new ArrayList<>();
        try (CloseableIterable<FileScanTask> scanTasks = table.newScan().planFiles()) {
            scanTasks.forEach(tasks::add);
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        assertThat(tasks).isNotEmpty();
        return tasks.get(0).file().path().toString();
    }

    private List<String> findAllDataFilePaths(Table table) {
        table.refresh();
        List<String> paths = new ArrayList<>();
        try (CloseableIterable<FileScanTask> scanTasks = table.newScan().planFiles()) {
            for (FileScanTask task : scanTasks) {
                paths.add(task.file().path().toString());
            }
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return paths;
    }

    private void commitDeletes(Table table, List<DeleteFile> deleteFiles) {
        var rowDelta = table.newRowDelta();
        deleteFiles.forEach(rowDelta::addDeletes);
        rowDelta.commit();
    }

    private int countDeleteFiles(Table table) {
        table.refresh();
        int count = 0;
        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                count += task.deletes().size();
            }
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return count;
    }

    private static long totalDataFileBytes(Table table) {
        table.refresh();
        long total = 0;
        try (var tasks = table.newScan().planFiles()) {
            for (var task : tasks) {
                long length = table.io().newInputFile(task.file().location()).getLength();
                assertThat(length).isEqualTo(task.file().fileSizeInBytes());
                total = Math.addExact(total, length);
            }
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
        return total;
    }

    private List<Record> readAllRows(Table table) {
        table.refresh();
        return readRowsAtSnapshot(table, table.currentSnapshot().snapshotId());
    }

    private List<Record> readRowsAtSnapshot(Table table, long snapshot) {
        List<Record> allRows = new ArrayList<>();
        Schema schema = table.schema();

        try (CloseableIterable<FileScanTask> tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (FileScanTask task : tasks) {
                try (CloseableIterable<Record> reader = Parquet
                        .read(table.io().newInputFile(task.file().path().toString()))
                        .project(schema)
                        .createReaderFunc(fs ->
                                GenericParquetReaders.buildReader(schema, fs))
                        .build()) {
                    reader.forEach(allRows::add);
                }
            }
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return allRows;
    }
}
