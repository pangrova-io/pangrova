package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.AppendCompactCoordinator;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonUnbucketedCompactionPlanningTest {
    @TempDir java.nio.file.Path directory;

    @Test
    void officialBoundedPartitionCohortsCommitOneExactSnapshotAndReopenOriginalReceipt() throws Exception {
        verify(directory, localCatalogs(directory), 2);
    }

    @Test
    void twoExactPartitionsCanShareOneSdkPlanningCohort() throws Exception {
        verify(directory, localCatalogs(directory), 4);
    }

    @Test
    void originalSingleBatchPathStillPublishesOneSnapshot() throws Exception {
        verify(directory, localCatalogs(directory), 6);
    }

    @Test
    void manyOriginalPartitionsRemainOneAtomicCompaction() throws Exception {
        verify(directory, localCatalogs(directory), 16, manyRegions());
    }

    static List<String> manyRegions() {
        return IntStream.range(0, 64).mapToObj(i -> "region-" + (63 - i) + "-partition").toList();
    }

    private static Supplier<Catalog> localCatalogs(java.nio.file.Path directory) {
        var warehouse = new Path(directory.resolve("warehouse").toString());
        return () -> new FileSystemCatalog(new LocalFileIO(), warehouse);
    }

    static void verify(java.nio.file.Path directory, Supplier<Catalog> catalogs, int limit) throws Exception {
        verify(directory, catalogs, limit, List.of("east", "west", "north"));
    }

    static void verify(java.nio.file.Path directory, Supplier<Catalog> catalogs, int limit,
            List<String> regions) throws Exception {
        var id = Identifier.create("db", "partitioned");
        try (var catalog = catalogs.get()) {
            catalog.createDatabase("db", true);
            catalog.createTable(id, Schema.newBuilder().column("region", DataTypes.STRING())
                    .column("id", DataTypes.BIGINT()).partitionKeys("region")
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option(CoreOptions.COMPACTION_FILE_NUM_LIMIT.key(), Integer.toString(limit))
                    .option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2").build(), false);
            try (var initialCatalog = catalogs.get()) {
                var table = (FileStoreTable) initialCatalog.getTable(id);
                append(table, directory, 0, regions);
                append(table, directory, 1, regions);
                verifyPublished(catalogs, id, table, limit, regions.size());
            }
        }
    }

    private static void verifyPublished(Supplier<Catalog> catalogs, Identifier id,
            FileStoreTable table, int limit, int partitions) throws Exception {
        long inputFiles = 2L * partitions;
        var source = table.snapshotManager().latestSnapshot();
        assertThat(fileCount(table, source)).isEqualTo(inputFiles);
        var originalRows = rows(table);
        assertThat(originalRows).hasSize(Math.toIntExact(inputFiles));

        var first = new AppendCompactCoordinator(table, false);
        first.run();
        assertThat(first.batchRemainFiles()).isEqualTo(limit < inputFiles);
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "owner", 1,
                PaimonReadBinder.version(table, source).token());
        var arguments = Map.of("arg0", "db.partitioned");
        try (var owner = catalogs.get()) {
            var result = new PaimonMetadata(owner, "partition_fixture", new PaimonSplitRegistry())
                    .executeCompaction(null, arguments, run).get(0);
            assertThat(result.getString("compaction_observation")).isEqualTo("COMMITTED");
            assertThat(result.getLong("planned_buckets")).isEqualTo((long) partitions);
            assertThat(result.getLong("committed_snapshot_id")).isEqualTo(source.id() + 1);
            assertThat(result.getLong("files_compacted")).isEqualTo(inputFiles);
            assertThat(result.getLong("files_produced")).isEqualTo((long) partitions);

            try (var reopened = catalogs.get()) {
                var fresh = (FileStoreTable) reopened.getTable(id);
                var published = fresh.snapshotManager().latestSnapshot();
                assertThat(published.id()).isEqualTo(result.getLong("committed_snapshot_id"));
                assertThat(published.uuid()).isEqualTo(result.getString("committed_snapshot_uuid"));
                assertThat(fileCount(fresh, published)).isEqualTo((long) partitions);
                assertThat(fileCount(fresh, source)).isEqualTo(inputFiles);
                assertThat(rows(fresh)).isEqualTo(originalRows);
                assertThat(rows(fresh.copy(Map.of("scan.snapshot-id", Long.toString(source.id())))))
                        .isEqualTo(originalRows);
                var replay = new PaimonMetadata(reopened, "partition_fixture", new PaimonSplitRegistry())
                        .executeCompaction(null, arguments, run).get(0);
                assertThat(replay.getLong("committed_snapshot_id")).isEqualTo(published.id());
                assertThat(replay.getString("committed_snapshot_uuid")).isEqualTo(published.uuid());
                assertThat(replay.getLong("files_compacted")).isEqualTo(inputFiles);
                assertThat(replay.getLong("files_produced")).isEqualTo((long) partitions);
                assertThat(replay.getLong("planned_buckets")).isEqualTo((long) partitions);
                assertThat(fresh.snapshotManager().latestSnapshot().id()).isEqualTo(published.id());
            }
        }
    }

    private static void append(FileStoreTable table, java.nio.file.Path directory, long id,
            List<String> regions) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var spill = new IOManagerImpl(directory.resolve("append-spill").toString());
             var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(spill);
            for (String region : regions) {
                writer.write(GenericRow.of(BinaryString.fromString(region), id));
            }
            commit.commit(writer.prepareCommit());
        }
    }

    private static long fileCount(FileStoreTable table, Snapshot source) {
        var entries = table.store().newScan().withSnapshot(source).withKind(ScanMode.ALL).readFileIterator();
        long count = 0;
        while (entries.hasNext()) {
            entries.next();
            count++;
        }
        return count;
    }

    private static Set<String> rows(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        var result = new HashSet<String>();
        try (var it = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (it.hasNext()) {
                var row = it.next();
                assertThat(result.add(row.getString(0) + ":" + row.getLong(1))).isTrue();
            }
        }
        return result;
    }
}
