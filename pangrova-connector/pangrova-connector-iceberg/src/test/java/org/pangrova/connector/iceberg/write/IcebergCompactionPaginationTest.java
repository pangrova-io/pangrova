package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.handle.IcebergTableIdentity;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual SDK pagination, bounded ordering spill and original snapshot publication. */
class IcebergCompactionPaginationTest {
    private static final String NAMESPACE = "compact_db";
    private static final Schema TEST_SCHEMA = new Schema(
            Types.NestedField.optional(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));

    @TempDir Path warehouse;
    private HadoopCatalog catalog;

    @BeforeEach
    void setUp() {
        HadoopTestGuard.assumeHadoopCompatible();
        catalog = new HadoopCatalog(new Configuration(), warehouse.toString());
        catalog.createNamespace(Namespace.of(NAMESPACE));
    }

    @AfterEach
    void closeCatalog() throws IOException {
        if (catalog != null) {
            catalog.close();
        }
    }

    @Test
    void referenceBudgetPagesReopenAndPublishEveryOriginalPartitionGroup() throws Exception {
        var id = TableIdentifier.of(NAMESPACE, "reference_budget_compaction");
        var table = catalog.createTable(id, TEST_SCHEMA,
                PartitionSpec.builderFor(TEST_SCHEMA).identity("name").build(), Map.of("format-version", "2"));
        long value = 0;
        for (String name : List.of("blue", "red", "green")) {
            writePartitionFile(table, name, ++value);
            writePartitionFile(table, name, ++value);
        }
        var before = table.currentSnapshot();
        var metadata = ((HasTableOperations) table).operations().current();
        var physical = IcebergTableIdentity.of(metadata);
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                IcebergTableIdentity.currentVersion(metadata).token());
        long bytes = 4L * 1024 * 1024;
        var limits = new IcebergCompactionDataStage.Limits(2, bytes, 1, bytes, bytes / 2);
        var scratch = Files.createDirectory(warehouse.resolve("planning-scratch"));
        long sortBytes = 32L * 1024;
        var memoryWindow = new IcebergCompactionGroupPlanner.Window(4, 8, 1_000_000, sortBytes, scratch);
        var memory = new IcebergCompactionMaintenance(() -> table, limits, memoryWindow, () -> {});
        var allPlan = memory.plan(run, physical,
                new CompactionPlan.Budget(4, 1_000_000, 2, bytes, bytes, 1, bytes), () -> {});
        var all = memory.nextPage(CompactionPlanPage.Cursor.start(allPlan), () -> {});
        assertThat(all.groups()).hasSize(3);
        assertThat(all.next()).isEmpty();
        // Six file tasks exceed this two-task ordering window, forcing the same
        // actual SDK descriptors through the bounded external-sort path.
        var window = new IcebergCompactionGroupPlanner.Window(4, 2, 1_000_000, sortBytes, scratch);
        var spilled = IcebergCompactionGroupPlanner.plan(table, before.snapshotId(), limits, window, group -> {
            try (var scratchFiles = Files.list(scratch)) {
                assertThat(scratchFiles).isNotEmpty();
            }
        });
        assertThat(spilled.selectedFiles()).isEqualTo(6);
        try (var scratchFiles = Files.list(scratch)) {
            assertThat(scratchFiles).isEmpty();
        }
        var maintenance = new IcebergCompactionMaintenance(() -> table, limits, window, () -> {});
        var countPlan = maintenance.plan(run, physical,
                new CompactionPlan.Budget(1, 1_000_000, 2, bytes, bytes, 1, bytes), () -> {});
        var countPage = maintenance.nextPage(CompactionPlanPage.Cursor.start(countPlan), () -> {});
        int tokenBytes = countPage.next().orElseThrow().token().orElseThrow().length();
        int largest = all.groups().stream().mapToInt(group -> group.inputReference().length()).max().orElseThrow();
        int pageBytes = largest + 2 * tokenBytes;
        assertThat(all.groups().stream().mapToInt(group -> group.inputReference().length()).sum())
                .isGreaterThan(pageBytes);
        var plan = maintenance.plan(run, physical,
                new CompactionPlan.Budget(4, pageBytes, 2, bytes, bytes, 1, bytes), () -> {});
        var settlements = new ArrayList<CompactionMaintenance.Settlement>();
        var observed = new ArrayList<CompactionPlan.Group>();
        try (var independent = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            var reopened = independent.loadTable(id);
            var recovery = new IcebergCompactionMaintenance(() -> reopened, limits, window, () -> {});
            var cursor = CompactionPlanPage.Cursor.start(plan);
            while (true) {
                var page = maintenance.nextPage(cursor, () -> {});
                assertThat(recovery.nextPage(cursor, () -> {})).isEqualTo(page);
                try (var scratchFiles = Files.list(scratch)) {
                    assertThat(scratchFiles).isEmpty();
                }
                assertThat(page.groups()).hasSize(1);
                int wireBytes = cursor.token().map(String::length).orElse(0)
                        + page.groups().get(0).inputReference().length()
                        + page.next().flatMap(CompactionPlanPage.Cursor::token).map(String::length).orElse(0);
                assertThat(wireBytes).isLessThanOrEqualTo(pageBytes);
                observed.addAll(page.groups());
                var attempt = new CompactionStage.Attempt(plan, page.groups().get(0), UUID.randomUUID());
                var receipt = recovery.stage(attempt, () -> {});
                settlements.add(new CompactionMaintenance.Settlement(page,
                        page.verifyStaged(List.of(attempt), List.of(receipt))));
                if (page.next().isEmpty()) {
                    break;
                }
                cursor = page.next().orElseThrow();
            }
        }
        assertThat(observed).containsExactlyElementsOf(all.groups());
        assertThat(settlements).hasSize(3);
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(before.snapshotId());
        assertThat(maintenance.publish(plan, settlements::forEach, () -> {}))
                .isEqualTo(new CompactionMaintenance.Publication(6, 3, false));
        table.refresh();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(before.snapshotId());
        try (var rows = IcebergGenerics.read(table).build()) {
            assertThat(rows).extracting(row -> row.getField("id"))
                    .containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L, 6L);
        }
        try (var oldFiles = table.newScan().useSnapshot(before.snapshotId()).planFiles();
                var newFiles = table.newScan().planFiles()) {
            assertThat(oldFiles).hasSize(6);
            assertThat(newFiles).hasSize(3);
        }
        verifyOriginalReplay(id, table, before.snapshotId(), plan, limits, window, settlements);
    }

    private void verifyOriginalReplay(TableIdentifier id, Table table, long before, CompactionPlan plan,
            IcebergCompactionDataStage.Limits limits, IcebergCompactionGroupPlanner.Window window,
            List<CompactionMaintenance.Settlement> settlements) throws IOException {
        long published = table.currentSnapshot().snapshotId();
        var summary = table.currentSnapshot().summary();
        assertThat(summary.get(IcebergCompactionPublicationEvidence.PROPERTY)).hasSize(64);
        assertThat(summary.get(SnapshotSummary.DELETED_FILES_PROP)).isEqualTo("6");
        assertThat(summary.get(SnapshotSummary.ADDED_FILES_PROP)).isEqualTo("3");
        // Reopen the independently committed metadata, not the original
        // in-memory connector instance or any local stage result.
        var expected = new CompactionMaintenance.Publication(6, 3, true);
        try (var independent = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            var reopened = independent.loadTable(id);
            var recovery = new IcebergCompactionMaintenance(() -> reopened, limits, window, () -> {});
            assertThat(recovery.publish(plan, settlements::forEach, () -> {})).isEqualTo(expected);
            reopened.refresh();
            assertThat(reopened.currentSnapshot().snapshotId()).isEqualTo(published);
        }

        // A normal later APPEND must neither obscure the original REPLACE
        // receipt nor be overwritten by replaying the earlier maintenance run.
        writePartitionFile(table, "blue", 7);
        table.refresh();
        long latest = table.currentSnapshot().snapshotId();
        assertThat(latest).isNotEqualTo(published);
        try (var independent = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            var reopened = independent.loadTable(id);
            var recovery = new IcebergCompactionMaintenance(() -> reopened, limits, window, () -> {});
            assertThat(recovery.publish(plan, settlements::forEach, () -> {})).isEqualTo(expected);
            reopened.refresh();
            assertThat(reopened.currentSnapshot().snapshotId()).isEqualTo(latest);
            assertThat(reopened.snapshot(published).parentId()).isEqualTo(before);
            try (var rows = IcebergGenerics.read(reopened).build()) {
                assertThat(rows).extracting(row -> row.getField("id"))
                        .containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L, 6L, 7L);
            }
        }
    }

    @Test
    void canonicalOrderingPreservesSdkDeleteApplicabilityInMixedSnapshot() throws Exception {
        var id = TableIdentifier.of(NAMESPACE, "ordered_plain_and_delete_files");
        var table = catalog.createTable(id, TEST_SCHEMA,
                PartitionSpec.builderFor(TEST_SCHEMA).identity("name").build(), Map.of("format-version", "2"));
        long value = 0;
        for (String name : List.of("blue", "red", "green")) {
            writePartitionFile(table, name, ++value);
            writePartitionFile(table, name, ++value);
        }
        DataFile deleted;
        try (var tasks = table.newScan().planFiles()) {
            deleted = java.util.stream.StreamSupport.stream(tasks.spliterator(), false)
                    .filter(task -> "blue".equals(task.file().partition().get(0, Object.class).toString()))
                    .map(FileScanTask::file).findFirst().orElseThrow();
        }
        table.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(table, deleted, List.of(0L)))
                .commit();
        long snapshot = table.currentSnapshot().snapshotId();
        long bytes = 4L * 1024 * 1024;
        var limits = new IcebergCompactionDataStage.Limits(2, bytes, 1, bytes, bytes / 2);
        var scratch = Files.createDirectory(warehouse.resolve("mixed-order-scratch"));
        var window = new IcebergCompactionGroupPlanner.Window(2, 2, 1_000_000, 32L * 1024, scratch);
        var selected = new ArrayList<String>();
        var summary = IcebergCompactionGroupPlanner.plan(table, snapshot, limits, window, group -> {
            var tasks = IcebergCompactionGroupCodec.decode(table, snapshot, group.metadata().bytes(),
                    group.metadata().sha256(), limits);
            for (var task : tasks) {
                assertThat(task.deletes()).isEmpty();
                selected.add(task.file().partition().get(0, Object.class).toString());
            }
        });
        assertThat(summary.scannedFiles()).isEqualTo(6);
        assertThat(summary.selectedFiles()).isEqualTo(4);
        assertThat(summary.eligibleButDeferredFiles()).isEqualTo(1);
        assertThat(summary.otherFiles()).isEqualTo(1);
        assertThat(summary.groups()).isEqualTo(2);
        assertThat(selected).containsExactlyInAnyOrder("red", "red", "green", "green");
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
        try (var scratchFiles = Files.list(scratch)) {
            assertThat(scratchFiles).isEmpty();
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

}
