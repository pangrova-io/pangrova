package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.paimon.index.PaimonSnapshotAwareMetadata;

import java.nio.file.Files;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual ordinary SDK compaction across finite writer windows, without intermediate commits. */
class PaimonBucketedWriterWindowTest {
    @TempDir java.nio.file.Path directory;

    @Test
    void ordinaryCompactionPublishesAllWriterWindowsInOneSdkSnapshot() throws Exception {
        try (var catalog = new FileSystemCatalog(new LocalFileIO(),
                new Path(directory.resolve("ordinary-warehouse").toString()))) {
            verifyOrdinaryWriterWindows(catalog, directory);
        }
    }

    @Test
    void originalSdkPartitionValuesSurviveRealBoundedSortSpill() throws Exception {
        var spill = directory.resolve("bucket-sort");
        Files.createDirectories(spill);
        var options = CoreOptions.fromMap(Map.of(CoreOptions.SORT_SPILL_BUFFER_SIZE.key(), "128 kb",
                CoreOptions.PAGE_SIZE.key(), "32 kb", CoreOptions.LOCAL_SORT_MAX_NUM_FILE_HANDLES.key(), "4",
                CoreOptions.WRITE_BUFFER_MAX_DISK_SIZE.key(), "16 mb"));
        Set<String> expected = new HashSet<>();
        try (var plan = new PaimonCompactionBucketPlan(2, options, spill.toString())) {
            for (int i = 0; i < 10_000; i++) {
                int key = i * 31 % 1_000;
                int bucket = i * 13 % 7;
                var partition = new BinaryRow(2);
                var writer = new BinaryRowWriter(partition);
                writer.writeString(0, BinaryString.fromString("region-" + key));
                writer.writeInt(1, key % 365);
                writer.complete();
                plan.add(partition, bucket);
                expected.add("region-" + key + ":" + key % 365 + ":" + bucket);
            }
            plan.finish();
            try (var files = Files.walk(spill)) {
                assertThat(files.filter(Files::isRegularFile).count()).isPositive();
            }
            Set<String> observed = new HashSet<>();
            for (var group = plan.next(); group != null; group = plan.next()) {
                var partition = group.partition();
                assertThat(observed.add(partition.getString(0) + ":" + partition.getInt(1)
                        + ":" + group.bucket())).isTrue();
            }
            assertThat(observed).hasSize(7_000).isEqualTo(expected);
        }
        try (var files = Files.walk(spill)) {
            assertThat(files.filter(Files::isRegularFile).count()).isZero();
        }
    }

    static void verifyOrdinaryWriterWindows(Catalog catalog, java.nio.file.Path directory) throws Exception {
        catalog.createDatabase("db", true);
        var id = Identifier.create("db", "ordinary_fixed_append");
        catalog.createTable(id, Schema.newBuilder().column("region", DataTypes.STRING())
                .column("id", DataTypes.BIGINT()).column("value", DataTypes.BIGINT())
                .partitionKeys("region").option("bucket", "2").option("bucket-key", "id")
                .option("file.format", "parquet").option("compaction.min.file-num", "1000")
                .option(CoreOptions.WRITE_MAX_WRITERS_TO_SPILL.key(), "1").build(), false);
        var table = (FileStoreTable) catalog.getTable(id);
        for (int i = 0; i < 3; i++) append(table, directory.resolve("append-spill"), i);
        var parent = table.snapshotManager().latestSnapshot();
        var expected = rows(table);
        assertThat(expected).hasSize(48);
        var before = new PaimonSnapshotAwareMetadata(table);
        assertThat(before.listFilesAtSnapshot(Long.toString(parent.id()))).hasSize(12);
        assertThat(table.coreOptions().writeMaxWritersToSpill()).isOne();
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                PaimonReadBinder.version(table, parent).token());
        var compacted = PaimonCompaction.execute(table, directory.resolve("ordinary-spill").toString(),
                Optional.of(run));
        assertThat(compacted.plannedBuckets()).isEqualTo(4);
        assertThat(compacted.metrics()).hasValueSatisfying(metrics -> {
            assertThat(metrics.filesCompacted()).isEqualTo(12);
            assertThat(metrics.filesProduced()).isEqualTo(4);
        });
        var receipt = compacted.receipt().orElseThrow();
        assertThat(receipt.snapshotId()).isEqualTo(parent.id() + 1);
        var reopened = (FileStoreTable) catalog.getTable(id);
        var committed = reopened.snapshotManager().latestSnapshot();
        assertThat(committed.id()).isEqualTo(receipt.snapshotId());
        assertThat(committed.uuid()).isEqualTo(receipt.snapshotUuid());
        assertThat(committed.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(rows(reopened)).isEqualTo(expected);
        assertThat(rows(reopened.copy(Map.of("scan.snapshot-id", Long.toString(parent.id()))))).isEqualTo(expected);
        assertThat(PaimonCompaction.execute(reopened, directory.resolve("ordinary-replay").toString(),
                Optional.of(run))).isEqualTo(compacted);
    }

    private static void append(FileStoreTable table, java.nio.file.Path spill, long value) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var io = new IOManagerImpl(spill.toString());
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
