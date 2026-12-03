package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Real Paimon 2.1.1 SDK plain append compaction; structural closure only, no retained publication authority. */
class PaimonCompactionManifestClosureTest {
    @TempDir java.nio.file.Path directory;

    @Test
    void compactedSdkSnapshotSelectsExactLiveFilesAndAlignedSidecars() throws Exception {
        var io = new LocalFileIO();
        var budget = new PaimonManifestClosure.Budget(16_000_000, 100, 2_000, 2_000, 200_000);
        try (var catalog = new FileSystemCatalog(io, new Path(directory.resolve("warehouse").toString()))) {
            catalog.createDatabase("db", true);
            var id = Identifier.create("db", "events");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("manifest.merge-min-count", "1000")
                    .option("file-index.bloom-filter.columns", "id")
                    .option("file-index.in-manifest-threshold", "0 b").build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            append(table, 10);
            append(table, 20);
            append(table, 30);
            var parent = table.snapshotManager().latestSnapshot();
            assertThat(parent.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
            var original = PaimonManifestClosure.inspectAppendSelection(table, parent, io, budget);
            assertThat(original.dataFiles()).hasSize(3);

            // The official SDK unbucketed append compaction task, not a synthetic
            // Snapshot or a primary-key bucket compaction.
            var files = table.newReadBuilder().newScan().plan().splits().stream()
                    .map(split -> (DataSplit) split).flatMap(split -> split.dataFiles().stream()).toList();
            var task = new AppendCompactTask(BinaryRow.EMPTY_ROW, files);
            String owner = table.coreOptions().createCommitUser();
            try (var spill = new IOManagerImpl(directory.resolve("spill").toString());
                 var writer = table.newWrite(owner);
                 var commit = table.newCommit(owner)) {
                writer.withIOManager(spill);
                var message = task.doCompact(table, (BaseAppendFileStoreWrite) writer.getWrite());
                commit.commit(List.of(message));
            }
            table.snapshotManager().invalidateCache();
            var current = table.snapshotManager().latestSnapshot();
            assertThat(current.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
            assertThat(current.id()).isNotEqualTo(parent.id());

            var selected = PaimonManifestClosure.inspectCompactionSelection(table, current, io, budget, () -> {});
            var sdkLive = new HashSet<String>();
            var sdkObjects = new HashSet<String>();
            for (var split : table.newSnapshotReader().withSnapshot(current).read().dataSplits()) {
                var pathFactory = table.store().pathFactory()
                        .createDataFilePathFactory(split.partition(), split.bucket());
                for (var file : split.dataFiles()) {
                    sdkLive.add(pathFactory.toPath(file).toString());
                    file.collectFiles(pathFactory).forEach(member -> sdkObjects.add(member.toString()));
                }
            }
            assertThat(selected.dataFiles().keySet()).containsExactlyInAnyOrderElementsOf(sdkLive);
            assertThat(selected.dataFiles()).hasSize(1);
            assertThat(selected.dataFiles().keySet()).doesNotContainAnyElementsOf(original.dataFiles().keySet());
            assertThat(sdkObjects).anyMatch(path -> path.endsWith(".index"));
            assertThat(selected.objects()).extracting(CatalogObjectMembership.Required::uri)
                    .containsAll(sdkObjects).doesNotContainAnyElementsOf(original.dataFiles().keySet())
                    .doesNotHaveDuplicates();
            for (var member : selected.objects()) {
                if (member.expectedBytes() >= 0) {
                    assertThat(Files.size(java.nio.file.Path.of(member.uri()))).isEqualTo(member.expectedBytes());
                }
            }
            assertThat(PaimonManifestClosure.inspectAppendSelection(table, parent, io, budget)).isEqualTo(original);
            var read = table.newReadBuilder();
            var values = new ArrayList<Long>();
            try (var input = read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
                while (input.hasNext()) values.add(input.next().getLong(0));
            }
            assertThat(values).containsExactlyInAnyOrder(10L, 20L, 30L);
        }
    }

    private static void append(FileStoreTable table, long value) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(GenericRow.of(value));
            commit.withOperation(Snapshot.Operation.WRITE);
            commit.commit(writer.prepareCommit());
        }
    }
}
