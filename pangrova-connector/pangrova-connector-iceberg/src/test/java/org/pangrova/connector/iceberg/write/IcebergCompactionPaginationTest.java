package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.handle.IcebergTableIdentity;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
    void configuredOwnerUsesTheOriginalOrdinaryPolicyAndRetainedMetadataPages() throws Exception {
        long target = 2L * 1024 * 1024;
        var table = catalog.createTable(TableIdentifier.of(NAMESPACE, "configured_compaction"), TEST_SCHEMA,
                PartitionSpec.builderFor(TEST_SCHEMA).identity("name").build(), Map.of("format-version", "2",
                        org.apache.iceberg.TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, Long.toString(target)));
        writePartitionFile(table, "blue", 1L);
        writePartitionFile(table, "blue", 2L);
        writePartitionFile(table, "red", 3L);
        writePartitionFile(table, "red", 4L);
        var metadata = ((HasTableOperations) table).operations().current();
        var identity = IcebergTableIdentity.of(metadata);
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                IcebergTableIdentity.currentVersion(metadata).token());
        long bytes = 2 * target;
        var budget = new CompactionPlan.Budget(1, 1_000_000, 2, bytes, bytes, 2, bytes);
        var original = new IcebergCompactionMaintenance(() -> table,
                new IcebergCompactionDataStage.Limits(IcebergCompactionExecutor.MAX_COMPACTION_SOURCE_FILES,
                        Long.MAX_VALUE, IcebergCompactionExecutor.MAX_COMPACTION_SOURCE_FILES, Long.MAX_VALUE, target),
                new IcebergCompactionGroupPlanner.Window(64, 1024, 8L * 1024 * 1024), () -> {});
        var configured = IcebergCompactionMaintenance.configuredOrdinary(table, () -> table, () -> {});
        var retained = IcebergCompactionMaintenance.configuredRetainedPlanning(table);
        var plan = original.plan(run, identity, budget, () -> {});
        assertThat(configured.plan(run, identity, budget, () -> {})).isEqualTo(plan);
        assertThat(retained.plan(run, identity, budget, () -> {})).isEqualTo(plan);
        var cursor = CompactionPlanPage.Cursor.start(plan);
        int groups = 0;
        while (true) {
            var page = original.nextPage(cursor, () -> {});
            assertThat(configured.nextPage(cursor, () -> {})).isEqualTo(page);
            assertThat(retained.nextPage(cursor, () -> {})).isEqualTo(page);
            groups += page.groups().size();
            if (page.next().isEmpty()) break;
            cursor = page.next().orElseThrow();
        }
        assertThat(groups).isEqualTo(2);
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(metadata.currentSnapshot().snapshotId());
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
                assertOriginalScopeFingerprint(table, before.snapshotId(), page.groups().get(0), limits);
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
        publishWithoutPartialVisibility(id, before.snapshotId(), maintenance, plan, settlements);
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


    @Test
    void sortedPlanPreviewBindsExactSdkOrderAndReopensItsBoundedPages() throws Exception {
        var id = TableIdentifier.of(NAMESPACE, "sorted_group_metadata");
        var table = catalog.createTable(id, TEST_SCHEMA,
                PartitionSpec.builderFor(TEST_SCHEMA).identity("name").build(), Map.of("format-version", "2"));
        table.replaceSortOrder().asc(Expressions.truncate("name", 1), NullOrder.NULLS_FIRST)
                .desc("id", NullOrder.NULLS_LAST).commit();
        long value = 0;
        for (String name : List.of("mountain", "sea", "forest")) {
            writePartitionFile(table, name, ++value);
            writePartitionFile(table, name, ++value);
        }
        long snapshot = table.currentSnapshot().snapshotId();
        long bytes = 4L * 1024 * 1024;
        var limits = new IcebergCompactionDataStage.Limits(2, bytes, 1, bytes, bytes / 2);
        var scratch = Files.createDirectory(warehouse.resolve("sorted-planning-scratch"));
        var window = new IcebergCompactionGroupPlanner.Window(4, 2, 1_000_000, 64 * 1024, scratch);
        var budget = new CompactionPlan.Budget(1, 1_000_000, 2, bytes, bytes, 1, bytes);
        var order = IcebergCompactionOrder.sorted(table);
        var preview = IcebergCompactionMaintenance.sortedMetadataPreview(() -> table, limits, window);
        var plan = originalPlan(table, preview, budget);
        var originalFiles = new java.util.HashSet<String>();
        try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            tasks.forEach(task -> originalFiles.add(task.file().location()));
        }
        var observed = new java.util.HashSet<String>();
        List<CompactionPlanPage> pages = new ArrayList<>();
        try (var independent = new HadoopCatalog(new Configuration(), warehouse.toString());
                var traversal = preview.openPlanCursor(plan, () -> {}).orElseThrow()) {
            var reopened = independent.loadTable(id);
            var recovery = IcebergCompactionMaintenance.sortedMetadataPreview(() -> reopened, limits, window);
            var cursor = CompactionPlanPage.Cursor.start(plan);
            while (true) {
                var page = traversal.next(() -> {});
                assertThat(recovery.nextPage(cursor, () -> {})).isEqualTo(page);
                assertThat(page.groups()).hasSize(1);
                pages.add(page);
                var group = page.groups().get(0);
                byte[] wire = Base64.getDecoder().decode(group.inputReference());
                assertThat((long) wire.length).isLessThanOrEqualTo(window.metadataBytes());
                var header = ByteBuffer.wrap(wire);
                assertThat(header.getInt()).isEqualTo(2);
                assertThat(header.getLong()).isEqualTo(snapshot);
                byte[] digest = new byte[32];
                header.get(digest);
                assertThat(digest).isEqualTo(order.digest());
                var tasks = IcebergCompactionGroupCodec.decode(reopened, snapshot, wire,
                        group.inputInventorySha256(), limits, order);
                assertThat(tasks).hasSize(2);
                for (var task : tasks) assertThat(observed.add(task.file().location())).isTrue();
                if (page.next().isEmpty()) break;
                cursor = page.next().orElseThrow();
            }
        }
        assertThat(pages).hasSize(3);
        assertThat(observed).isEqualTo(originalFiles);
        try (var files = Files.list(scratch)) {
            assertThat(files).isEmpty();
        }
        // Preview is only immutable SDK metadata, not a qualified Native stage or publication.
        var attempt = new CompactionStage.Attempt(plan, pages.get(0).groups().get(0), UUID.randomUUID());
        assertThatThrownBy(() -> preview.stage(attempt, () -> {})).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> preview.publish(plan, ignored -> {}, () -> {}))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);

        // Sort-order evolution does not change the data snapshot. Existing plan identity
        // still distinguishes the exact SDK order, including its ID and transformed fields.
        table.replaceSortOrder().asc("id", NullOrder.NULLS_FIRST).commit();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
        var changed = IcebergCompactionMaintenance.sortedMetadataPreview(() -> table, limits, window);
        var replacement = changed.plan(plan.run(), plan.table(), budget, () -> {});
        assertThat(replacement.fingerprint()).isNotEqualTo(plan.fingerprint());
        var replacementPage = changed.nextPage(CompactionPlanPage.Cursor.start(replacement), () -> {});
        assertThat(replacementPage.groups().get(0).scope().layoutFingerprint())
                .isNotEqualTo(pages.get(0).groups().get(0).scope().layoutFingerprint());
        assertThat(replacementPage.groups().get(0).inputInventorySha256())
                .isNotEqualTo(pages.get(0).groups().get(0).inputInventorySha256());
    }

    @Test
    void compactableTypedPartitionsRetainTheOriginalEncodedScopeFingerprint() throws Exception {
        var id = TableIdentifier.of(NAMESPACE, "typed_partition_scope");
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "day", Types.DateType.get()),
                Types.NestedField.optional(3, "amount", Types.DecimalType.of(10, 2)),
                Types.NestedField.optional(4, "label", Types.StringType.get()),
                Types.NestedField.optional(5, "region", Types.IntegerType.get()));
        var spec = PartitionSpec.builderFor(schema).identity("day").identity("amount")
                .identity("label").bucket("region", 16).build();
        var table = catalog.createTable(id, schema, spec, Map.of("format-version", "2"));
        for (long group = 0; group < 2; group++) {
            writeTypedPartitionFile(table, group, 2 * group + 1);
            writeTypedPartitionFile(table, group, 2 * group + 2);
        }
        long snapshot = table.currentSnapshot().snapshotId();
        var metadata = ((HasTableOperations) table).operations().current();
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                IcebergTableIdentity.currentVersion(metadata).token());
        long bytes = 4L * 1024 * 1024;
        var limits = new IcebergCompactionDataStage.Limits(2, bytes, 1, bytes, bytes / 2);
        var scratch = Files.createDirectory(warehouse.resolve("typed-scope-scratch"));
        var window = new IcebergCompactionGroupPlanner.Window(4, 2, 1_000_000, 32 * 1024, scratch);
        var maintenance = new IcebergCompactionMaintenance(() -> table, limits, window, () -> {});
        var plan = maintenance.plan(run, IcebergTableIdentity.of(metadata),
                new CompactionPlan.Budget(4, 1_000_000, 2, bytes, bytes, 1, bytes), () -> {});
        var page = maintenance.nextPage(CompactionPlanPage.Cursor.start(plan), () -> {});
        assertThat(page.groups()).hasSize(2);
        for (var group : page.groups()) {
            assertOriginalScopeFingerprint(table, snapshot, group, limits);
        }
        try (var independent = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            var reopened = independent.loadTable(id);
            var recovery = new IcebergCompactionMaintenance(() -> reopened, limits, window, () -> {});
            assertThat(recovery.nextPage(page.cursor(), () -> {})).isEqualTo(page);
        }
        var settlements = stageOriginalPages(maintenance, plan);
        assertThat(maintenance.publish(plan, settlements::forEach, () -> {}))
                .isEqualTo(new CompactionMaintenance.Publication(4, 2, false));
        table.refresh();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(snapshot);
        try (var rows = IcebergGenerics.read(table).build()) {
            assertThat(rows).extracting(row -> row.getField("id")).containsExactlyInAnyOrder(1L, 2L, 3L, 4L);
        }
    }

    private static void assertOriginalScopeFingerprint(Table table, long snapshot, CompactionPlan.Group group,
            IcebergCompactionDataStage.Limits limits) throws IOException {
        // Independently reconstruct the original v4 implementation's scope from the final SDK wire.
        var tasks = IcebergCompactionGroupCodec.decode(table, snapshot,
                Base64.getDecoder().decode(group.inputReference()), group.inputInventorySha256(), limits);
        var task = tasks.get(0);
        var digest = Sha256Digests.sha256();
        for (String part : new String[] {"pangrova-iceberg-compaction-partition-v1",
                Integer.toString(task.spec().specId()), task.file().partition().toString()}) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        assertThat(group.scope().partitionFingerprint()).isEqualTo(HexFormat.of().formatHex(digest.digest()));
    }

    private static void writeTypedPartitionFile(Table table, long group, long id) throws IOException {
        var row = GenericRecord.create(table.schema());
        row.setField("id", id);
        row.setField("day", group == 0 ? LocalDate.of(1969, 12, 31) : LocalDate.of(2024, 1, 1));
        row.setField("amount", new BigDecimal(group == 0 ? "-12.30" : "12.30"));
        row.setField("label", group == 0 ? "café" : null);
        row.setField("region", (int) group + 7);
        var partition = new PartitionKey(table.spec(), table.schema());
        partition.partition(new InternalRecordWrapper(table.schema().asStruct()).wrap(row));
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).withPartition(partition).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private void publishWithoutPartialVisibility(TableIdentifier id, long before,
            IcebergCompactionMaintenance maintenance, CompactionPlan plan,
            List<CompactionMaintenance.Settlement> settlements) throws IOException {
        // Preparing each settlement must not expose a partial SDK snapshot.
        try (var observer = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            assertThat(maintenance.publish(plan, visitor -> {
                for (var settlement : settlements) {
                    visitor.accept(settlement);
                    var visible = observer.loadTable(id);
                    visible.refresh();
                    assertThat(visible.currentSnapshot().snapshotId()).isEqualTo(before);
                    try (var files = visible.newScan().planFiles()) {
                        assertThat(files).hasSize(6);
                    } catch (IOException failure) {
                        throw new java.io.UncheckedIOException(failure);
                    }
                }
            }, () -> {})).isEqualTo(new CompactionMaintenance.Publication(6, 3, false));
        }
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

    @Test
    void actualPlannerAndStageUseTheAdmittedWorkerBudgets() throws Exception {
        var id = TableIdentifier.of(NAMESPACE, "admitted_worker_budget");
        var table = catalog.createTable(id, TEST_SCHEMA,
                PartitionSpec.builderFor(TEST_SCHEMA).identity("name").build(), Map.of("format-version", "2"));
        for (long value = 1; value <= 6; value++) {
            writePartitionFile(table, "blue", value);
        }
        long mb = 1024L * 1024;
        var configured = new IcebergCompactionDataStage.Limits(8, 16 * mb, 8, 16 * mb, 4 * mb);
        var work = new CompactionPlan.Budget(2, 1_000_000, 3, 4 * mb, 4 * mb, 1, 2 * mb);
        var window = new IcebergCompactionGroupPlanner.Window(4, 16, 1_000_000);
        var maintenance = new IcebergCompactionMaintenance(() -> table, configured, window, () -> {});
        var plan = originalPlan(table, maintenance, work);
        var settled = stageOriginalPages(maintenance, plan);
        assertThat(settled).hasSize(2);
        assertThat(settled.stream().flatMap(page -> page.page().groups().stream()))
                .hasSize(3).allSatisfy(group -> {
                    assertThat(group.inputFiles()).isEqualTo(2);
                    assertThat(group.inputBytes()).isLessThanOrEqualTo(work.maxInputBytesPerGroup());
                    assertThat(group.workingSetBytes()).isEqualTo(work.maxWorkingSetBytesPerGroup());
                });
        assertThat(settled.stream().flatMap(page -> page.receipts().stream()))
                .hasSize(3).allSatisfy(receipt -> {
                    assertThat(receipt.outputFiles()).isEqualTo(1);
                    assertThat(receipt.outputBytes()).isLessThanOrEqualTo(work.maxOutputBytesPerGroup());
                });
        assertThat(maintenance.publish(plan, settled::forEach, () -> {}))
                .isEqualTo(new CompactionMaintenance.Publication(6, 3, false));
        table.refresh();
        try (var rows = IcebergGenerics.read(table).build()) {
            assertThat(rows).extracting(row -> row.getField("id"))
                    .containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L, 6L);
        }
    }

    @Test
    void realSdkInventoryIsGroupedToFitTheNeutralSingleReferenceLimit() throws Exception {
        var id = TableIdentifier.of(NAMESPACE, "group_reference_limit");
        var table = catalog.createTable(id, TEST_SCHEMA,
                PartitionSpec.builderFor(TEST_SCHEMA).identity("name").build(), Map.of("format-version", "2"));
        writePartitionFile(table, "blue", 1);
        int framedBytes;
        try (var tasks = table.newScan().planFiles()) {
            framedBytes = IcebergCompactionGroupCodec.framedTaskBytes(tasks.iterator().next());
        }
        // The valid ordinary SDK task descriptors would form one group larger
        // than the connector's existing 64 KiB Base64 reference contract.
        int referenceLimit = 64 * 1024;
        int rawLimit = referenceLimit / 4 * 3;
        int fileCount = (rawLimit - IcebergCompactionGroupCodec.HEADER_BYTES) / framedBytes + 8;
        var append = table.newAppend();
        for (int index = 1; index < fileCount; index++) {
            append.appendFile(newPartitionFile(table, "blue", 1));
        }
        append.commit();
        long mb = 1024L * 1024;
        var limits = new IcebergCompactionDataStage.Limits(fileCount + 1, 64 * mb, 8, 64 * mb, 32 * mb);
        var window = new IcebergCompactionGroupPlanner.Window(4, fileCount + 1, 1_000_000);
        var maintenance = new IcebergCompactionMaintenance(() -> table, limits, window, () -> {});
        var work = new CompactionPlan.Budget(1, 1_000_000, fileCount + 1, 64 * mb,
                Long.MAX_VALUE, 8, 64 * mb);
        var plan = originalPlan(table, maintenance, work);
        var settled = stageOriginalPages(maintenance, plan);
        assertThat(settled).hasSize(2);
        int plannedFiles = 0;
        for (var page : settled) {
            var group = page.page().groups().get(0);
            assertThat(group.inputReference()).hasSizeLessThanOrEqualTo(referenceLimit);
            plannedFiles += group.inputFiles();
        }
        assertThat(plannedFiles).isEqualTo(fileCount);
        assertThat(maintenance.publish(plan, settled::forEach, () -> {}).inputFilesReplaced()).isEqualTo(fileCount);
        table.refresh();
        try (var rows = IcebergGenerics.read(table).build()) {
            assertThat(rows).hasSize(fileCount).allSatisfy(row -> assertThat(row.getField("id")).isEqualTo(1L));
        }
    }

    private static CompactionPlan originalPlan(Table table, IcebergCompactionMaintenance maintenance,
            CompactionPlan.Budget budget) {
        var metadata = ((HasTableOperations) table).operations().current();
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                IcebergTableIdentity.currentVersion(metadata).token());
        return maintenance.plan(run, IcebergTableIdentity.of(metadata), budget, () -> {});
    }

    private static List<CompactionMaintenance.Settlement> stageOriginalPages(
            IcebergCompactionMaintenance maintenance, CompactionPlan plan) {
        var settled = new ArrayList<CompactionMaintenance.Settlement>();
        var cursor = CompactionPlanPage.Cursor.start(plan);
        while (true) {
            var page = maintenance.nextPage(cursor, () -> {});
            var attempts = new ArrayList<CompactionStage.Attempt>();
            var receipts = new ArrayList<CompactionStage.Receipt>();
            for (var group : page.groups()) {
                var attempt = new CompactionStage.Attempt(plan, group, UUID.randomUUID());
                attempts.add(attempt);
                receipts.add(maintenance.stage(attempt, () -> {}));
            }
            settled.add(new CompactionMaintenance.Settlement(page, page.verifyStaged(attempts, receipts)));
            if (page.next().isEmpty()) {
                return List.copyOf(settled);
            }
            cursor = page.next().orElseThrow();
        }
    }

    private static void writePartitionFile(Table table, String name, long id) throws IOException {
        table.newAppend().appendFile(newPartitionFile(table, name, id)).commit();
    }

    private static DataFile newPartitionFile(Table table, String name, long id) throws IOException {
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
        return writer.toDataFile();
    }

}
