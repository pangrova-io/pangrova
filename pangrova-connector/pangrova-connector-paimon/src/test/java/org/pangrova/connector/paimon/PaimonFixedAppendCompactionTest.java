package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK fixed append buckets: exact physical scope, joined stage, and independent snapshot inventory. */
class PaimonFixedAppendCompactionTest {
    @TempDir java.nio.file.Path directory;

    @ParameterizedTest
    @CsvSource({"false,2", "true,2", "false,3", "true,3"})
    void fixedBucketStagesPreserveEachPartitionAndBucket(boolean writeOnly, int filesPerBucket) throws Exception {
        var io = new LocalFileIO();
        var warehouse = new Path(directory.resolve("warehouse").toString());
        try (var catalog = new FileSystemCatalog(io, warehouse)) {
            catalog.createDatabase("db", true);
            var id = Identifier.create("db", "fixed_append");
            catalog.createTable(id, Schema.newBuilder().column("region", DataTypes.STRING())
                    .column("id", DataTypes.BIGINT()).column("value", DataTypes.BIGINT())
                    .partitionKeys("region").option("bucket", "2").option("bucket-key", "id")
                    .option("file.format", "parquet").option("compaction.min.file-num", "1000")
                    .option("write-only", Boolean.toString(writeOnly)).build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            for (int i = 0; i < filesPerBucket; i++) {
                append(table, i);
            }
            var parent = table.snapshotManager().latestSnapshot();
            var original = PaimonManifestClosure.inspectAppendCompactedBase(table, parent, io,
                    PaimonManifestClosure.Budget.maximum(), () -> {});
            var expectedRows = rows(table);
            var identity = new TableIdentity("PAIMON", table.uuid(), table.location().toString(),
                    PaimonTableIdentity.schemaFingerprint(table.schema()));
            var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                    PaimonReadBinder.version(table, parent).token());
            var budget = new CompactionPlan.Budget(1, 1_000_000, 16, 16_000_000,
                    1_000_000_000L, 8, 16_000_000);
            var physical = new PaimonCompactionGroupBudget(16, 16_000_000, 8, 16_000_000);
            var maintenance = new PaimonCompactionMaintenance(() -> table, physical,
                    () -> directory.resolve("stage"));
            var plan = maintenance.plan(run, identity, budget, () -> {});
            var scope = new HashSet<String>();
            var staged = stagePages(maintenance, plan, scope, filesPerBucket);
            assertThat(scope).containsExactlyInAnyOrder("east:0", "east:1", "west:0", "west:1");
            assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(parent.id());
            publishAndCheck(table, parent, original, staged, io, expectedRows, filesPerBucket);
            var reopened = (FileStoreTable) catalog.getTable(id);
            assertThat(reopened.coreOptions().writeOnly()).isEqualTo(writeOnly);
            assertThat(reopened.coreOptions().toMap())
                    .doesNotContainKey(org.apache.paimon.CoreOptions.COMPACTION_FORCE_REWRITE_ALL_FILES.key());
            assertThat(rows(reopened.copy(Map.of("scan.snapshot-id", Long.toString(parent.id())))))
                    .isEqualTo(expectedRows);
        }
    }

    @Test
    void explicitCompactProcedureKeepsIngestionWriteOnlyAndHistoricalRows() throws Exception {
        var io = new LocalFileIO();
        var warehouse = new Path(directory.resolve("dedicated-warehouse").toString());
        try (var catalog = new FileSystemCatalog(io, warehouse)) {
            catalog.createDatabase("db", true);
            var id = Identifier.create("db", "dedicated_append");
            catalog.createTable(id, Schema.newBuilder().column("region", DataTypes.STRING())
                    .column("id", DataTypes.BIGINT()).column("value", DataTypes.BIGINT())
                    .partitionKeys("region").option("bucket", "2").option("bucket-key", "id")
                    .option("file.format", "parquet").option("write-only", "true").build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            for (int i = 0; i < 3; i++) append(table, i);
            var parent = table.snapshotManager().latestSnapshot();
            var expected = rows(table);
            var parentFiles = table.newSnapshotReader().withSnapshot(parent).read().dataSplits().stream()
                    .flatMap(split -> split.dataFiles().stream()).toList();
            assertThat(parentFiles).hasSize(12);
            long parentBytes = parentFiles.stream().mapToLong(file -> file.fileSize()).sum();
            var summary = new PaimonProcedureExecutor(catalog, directory.resolve("dedicated-spill").toString())
                    .execute("compact", Map.of("arg0", "db.dedicated_append")).get(0);
            assertThat(summary.getLong("files_compacted")).isEqualTo(12);
            assertThat(summary.getLong("files_produced")).isEqualTo(4);
            var reopened = (FileStoreTable) catalog.getTable(id);
            assertThat(reopened.coreOptions().writeOnly()).isTrue();
            var compacted = reopened.snapshotManager().latestSnapshot();
            assertThat(compacted.id()).isEqualTo(parent.id() + 1);
            var compactedFiles = reopened.newSnapshotReader().withSnapshot(compacted).read().dataSplits().stream()
                    .flatMap(split -> split.dataFiles().stream()).toList();
            assertThat(compactedFiles).hasSize(4);
            long compactedBytes = compactedFiles.stream().mapToLong(file -> file.fileSize()).sum();
            assertThat(summary.getLong("bytes_rewritten")).isEqualTo(parentBytes);
            assertThat(summary.getLong("bytes_saved")).isEqualTo(parentBytes - compactedBytes);
            assertThat(rows(reopened)).isEqualTo(expected);
            assertThat(rows(reopened.copy(Map.of("scan.snapshot-id", Long.toString(parent.id())))))
                    .isEqualTo(expected);
            append(reopened, 3);
            var current = (FileStoreTable) catalog.getTable(id);
            assertThat(current.coreOptions().writeOnly()).isTrue();
            assertThat(rows(current)).hasSize(64).containsAll(expected);
        }
    }

    @Test
    void referenceBudgetPagesReplayTheSameOrderedSdkGroups() throws Exception {
        var io = new LocalFileIO();
        var warehouse = new Path(directory.resolve("budget-warehouse").toString());
        try (var catalog = new FileSystemCatalog(io, warehouse)) {
            catalog.createDatabase("db", true);
            var id = Identifier.create("db", "bounded_pages");
            catalog.createTable(id, Schema.newBuilder().column("region", DataTypes.STRING())
                    .column("id", DataTypes.BIGINT()).column("value", DataTypes.BIGINT())
                    .partitionKeys("region").option("bucket", "2").option("bucket-key", "id")
                    .option("file.format", "parquet").option("compaction.min.file-num", "1000").build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            for (int i = 0; i < 3; i++) {
                append(table, i);
            }
            var parent = table.snapshotManager().latestSnapshot();
            var identity = new TableIdentity("PAIMON", table.uuid(), table.location().toString(),
                    PaimonTableIdentity.schemaFingerprint(table.schema()));
            var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                    PaimonReadBinder.version(table, parent).token());
            var physical = new PaimonCompactionGroupBudget(16, 16_000_000, 8, 16_000_000);
            var maintenance = new PaimonCompactionMaintenance(() -> table, physical,
                    () -> directory.resolve("page-spill"));
            var fullBudget = new CompactionPlan.Budget(4, 1_000_000, 16, 16_000_000,
                    1_000_000_000L, 8, 16_000_000);
            var full = maintenance.plan(run, identity, fullBudget, () -> {});
            var originals = maintenance.nextPage(CompactionPlanPage.Cursor.start(full), () -> {});
            assertThat(originals.groups()).hasSize(4);
            assertThat(originals.next()).isEmpty();
            int largest = originals.groups().stream().mapToInt(group -> group.inputReference().length())
                    .max().orElseThrow();
            int tokenBytes = PaimonCompactionMaintenance.issuedCursor(full, 1).token().orElseThrow().length();
            int bytes = largest + 2 * tokenBytes;
            int insufficientBytes = originals.groups().get(0).inputReference().length() + tokenBytes - 1;
            var insufficient = new CompactionPlan.Budget(4, insufficientBytes, 16, 16_000_000,
                    1_000_000_000L, 8, 16_000_000);
            var impossible = maintenance.plan(run, identity, insufficient, () -> {});
            assertThatThrownBy(() -> maintenance.nextPage(CompactionPlanPage.Cursor.start(impossible), () -> {}))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("group and its cursors exceed the page budget");
            assertThat(originals.groups().stream().mapToInt(group -> group.inputReference().length()).sum())
                    .isGreaterThan(bytes);
            var limit = new CompactionPlan.Budget(4, bytes, 16, 16_000_000,
                    1_000_000_000L, 8, 16_000_000);
            var plan = maintenance.plan(run, identity, limit, () -> {});
            var cursor = CompactionPlanPage.Cursor.start(plan);
            var observed = new ArrayList<CompactionPlan.Group>();
            int pages = 0;
            try (var reopened = new FileSystemCatalog(io, warehouse)) {
                var fresh = (FileStoreTable) reopened.getTable(id);
                var recovery = new PaimonCompactionMaintenance(() -> fresh, physical,
                        () -> directory.resolve("recovery-spill"));
                while (true) {
                    var page = maintenance.nextPage(cursor, () -> {});
                    assertThat(recovery.nextPage(cursor, () -> {})).isEqualTo(page);
                    assertThat(page.groups()).isNotEmpty();
                    int actualBytes = cursor.token().map(String::length).orElse(0)
                            + page.groups().stream().mapToInt(group -> group.inputReference().length()).sum()
                            + page.next().flatMap(CompactionPlanPage.Cursor::token).map(String::length).orElse(0);
                    assertThat(actualBytes).isLessThanOrEqualTo(bytes);
                    observed.addAll(page.groups());
                    pages++;
                    if (page.next().isEmpty()) break;
                    cursor = page.next().orElseThrow();
                }
            }
            assertThat(pages).isGreaterThan(1);
            assertThat(observed).containsExactlyElementsOf(originals.groups());
            assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(parent.id());
        }
    }

    private List<PaimonCompactionStageMessage.Verified> stagePages(
            PaimonCompactionMaintenance maintenance, CompactionPlan plan, Set<String> scope,
            int filesPerBucket) throws Exception {
        var cursor = CompactionPlanPage.Cursor.start(plan);
        var staged = new ArrayList<PaimonCompactionStageMessage.Verified>();
        while (true) {
            var page = maintenance.nextPage(cursor, () -> {});
            assertThat(page.groups()).hasSize(1);
            var group = page.groups().get(0);
            assertThat(group.scope().bucket()).isPresent();
            assertThat(maintenance.nextPage(cursor, () -> {})).isEqualTo(page);
            var attempt = new CompactionStage.Attempt(plan, group, UUID.randomUUID());
            var receipt = maintenance.stage(attempt, () -> {});
            var restored = maintenance.verifyStagedPage(page, List.of(attempt), List.of(receipt), () -> {}).get(0);
            var effect = restored.effect();
            assertThat(effect.removed()).hasSize(filesPerBucket);
            assertThat(effect.produced()).hasSize(1);
            var output = effect.produced().get(0);
            assertThat(output.bucket()).isEqualTo(group.scope().bucket().orElseThrow());
            assertThat(output.totalBuckets()).isEqualTo(2);
            assertThat(effect.removed()).allMatch(file -> file.partition().equals(output.partition())
                    && file.bucket() == output.bucket() && file.totalBuckets() == output.totalBuckets());
            scope.add(output.partition().getString(0) + ":" + output.bucket());
            staged.add(restored);
            if (page.next().isEmpty()) return List.copyOf(staged);
            cursor = page.next().orElseThrow();
        }
    }

    private void publishAndCheck(FileStoreTable table, Snapshot parent, PaimonManifestClosure.Selection original,
            List<PaimonCompactionStageMessage.Verified> staged, LocalFileIO io, Set<String> expected,
            int filesPerBucket)
            throws Exception {
        var messages = new ArrayList<CommitMessage>();
        var effects = new ArrayList<PaimonCompactionStageMessage.FileEffect>();
        for (var verified : staged) {
            // The verified SDK message is published as-is; its recorded length must still
            // match the canonical wire re-encoded from that same message.
            assertThat(PaimonCommitMessageCodec.encode(verified.message()).length)
                    .isEqualTo(verified.wireBytes());
            messages.add(verified.message());
            effects.add(verified.effect());
        }
        // Only this local SDK fixture commits; the authoritative production gate is unchanged.
        try (var commit = table.newCommit("fixed-append-fixture")) {
            commit.commit(messages);
        }
        table.snapshotManager().invalidateCache();
        var candidate = table.snapshotManager().latestSnapshot();
        assertThat(candidate.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        var current = PaimonManifestClosure.inspectCompactionSelection(table, candidate, io,
                PaimonManifestClosure.Budget.maximum(), () -> {});
        var delta = PaimonCompactionDelta.inspect(parent, original, candidate, current, effects, () -> {});
        assertThat(delta.removed()).hasSize(4 * filesPerBucket);
        assertThat(delta.produced()).hasSize(4);
        assertThat(rows(table)).isEqualTo(expected);
    }

    private void append(FileStoreTable table, long value) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var io = new IOManagerImpl(directory.resolve("append-spill").toString());
             var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(io);
            for (String region : List.of("east", "west")) {
                for (long id = 0; id < 8; id++) {
                    writer.write(GenericRow.of(BinaryString.fromString(region), id, value));
                }
            }
            commit.commit(writer.prepareCommit());
        }
    }

    private static Set<String> rows(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        var result = new HashSet<String>();
        try (var it = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (it.hasNext()) {
                var row = it.next();
                assertThat(result.add(row.getString(0) + ":" + row.getLong(1) + ":" + row.getLong(2))).isTrue();
            }
        }
        return result;
    }
}
