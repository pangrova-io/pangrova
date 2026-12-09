package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PostponeUtils;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual ordinary raw postpone routing, fixed buckets, row merges and one replayable SDK COMPACT commit. */
class PaimonPostponeRawCompactionIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "postpone_raw");
    private static final Map<String, String> COMPACT = Map.of("arg0", "db.postpone_raw");
    private static final Map<Long, Value> EXPECTED = Map.of(
            1L, new Value("east-final", 3, "east"), 3L, new Value("west-new", 2, "west"),
            4L, new Value("north-new", 1, "north"), 5L, new Value("south-final", 2, "south"),
            7L, new Value("south-second-final", 2, "south"));
    private static final Map<Long, Value> FIXED_SOURCE = Map.of(
            1L, new Value("east-old", 1, "east"), 3L, new Value("west-old", 1, "west"),
            5L, new Value("south-final", 2, "south"),
            7L, new Value("south-second-final", 2, "south"));

    @TempDir java.nio.file.Path directory;

    @Test
    void rawUpsertsDeletesAndFixedOnlyPartitionsPublishOneFullCompactSnapshot() throws Exception {
        var warehouse = new Path(directory.resolve("warehouse").toString());
        verify(() -> new FileSystemCatalog(new LocalFileIO(), warehouse));
    }

    static void verify(Supplier<Catalog> catalogs) throws Exception {
        long source;
        long readHint;
        int planned;
        ConnectorMaintenanceRun run;
        try (var catalog = catalogs.get()) {
            catalog.createDatabase("db", true);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("value", DataTypes.STRING()).column("seq", DataTypes.BIGINT())
                    .column("region", DataTypes.STRING()).partitionKeys("region").primaryKey("region", "id")
                    .option("bucket", "-2").option("file.format", "parquet").option("sequence.field", "seq")
                    .option("postpone.default-bucket-num", "2").option("compaction.min.file-num", "2")
                    .option(CoreOptions.WRITE_MAX_WRITERS_TO_SPILL.key(), "1").build(), false);
            appendFixed(reload(catalog), row(1, "east-old", 1, "east"), 2);
            readHint = reload(catalog).latestSnapshot().orElseThrow().id();
            appendFixed(reload(catalog), row(3, "west-old", 1, "west"), 3);
            appendFixed(reload(catalog), row(5, "south-old", 1, "south"), 4);
            appendFixed(reload(catalog), row(5, "south-final", 2, "south"), 4);
            var southSecond = row(7, "south-second-old", 1, "south");
            assertThat(physicalBucket(reload(catalog), southSecond, 4))
                    .isNotEqualTo(physicalBucket(reload(catalog), row(5, "south-final", 2, "south"), 4));
            appendFixed(reload(catalog), southSecond, 4);
            appendFixed(reload(catalog), row(7, "south-second-final", 2, "south"), 4);
            var first = row(1, "east-new", 2, "east");
            var other = row(2, "east-discarded", 1, "east");
            var delete = row(2, "east-discarded", 2, "east");
            delete.setRowKind(RowKind.DELETE);
            var finalEast = row(1, "east-final", 3, "east");
            var west = row(3, "west-new", 2, "west");
            var north = row(4, "north-new", 1, "north");
            appendRaw(reload(catalog), List.of(first, other));
            appendRaw(reload(catalog), List.of(delete));
            appendRaw(reload(catalog), List.of(finalEast));
            appendRaw(reload(catalog), List.of(west));
            appendRaw(reload(catalog), List.of(north));
            var table = reload(catalog);
            assertThat(table.bucketMode()).isEqualTo(BucketMode.POSTPONE_MODE);
            assertThat(table.coreOptions().writeMaxWritersToSpill()).isEqualTo(1);
            var parent = table.latestSnapshot().orElseThrow();
            source = parent.id();
            assertThat(PostponeUtils.getPostponeRowCounts(table, source).values()).containsExactlyInAnyOrder(4L, 1L, 1L);
            assertThat(PostponeUtils.getKnownNumBuckets(table, source).values()).containsExactlyInAnyOrder(2, 3, 4);
            assertThat(rows(table)).isEqualTo(FIXED_SOURCE);
            var original = PaimonPostponeRawCompaction.plan(table, parent).orElseThrow();
            var expectedFixed = PostponeUtils.getLevel0Buckets(table, source);
            var plannedFixed = original.fixedBuckets().values().stream().flatMap(Set::stream).toList();
            assertThat(plannedFixed).containsExactlyInAnyOrderElementsOf(expectedFixed);
            assertThat(plannedFixed).extracting(PostponeUtils.CompactBucket::totalBuckets)
                    .containsExactlyInAnyOrder(2, 3, 4, 4);
            // Compute intended physical bucket coverage independently with the official routing API.
            planned = plannedBuckets(table, source, List.of(first, other, delete, finalEast, west, north));
            assertThat(planned).isEqualTo(5);
            catalog.alterTable(TABLE, SchemaChange.setOption("scan.snapshot-id", Long.toString(readHint)), false);
            table = reload(catalog);
            assertThat(rows(table)).containsOnlyKeys(1L);
            run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1,
                    PaimonReadBinder.version(table, table.latestSnapshot().orElseThrow()).token());
        }

        long published;
        long inputFiles;
        long outputFiles;
        try (var catalog = catalogs.get(); var registry = new PaimonSplitRegistry()) {
            var metadata = new PaimonMetadata(catalog, "postpone", registry);
            var result = metadata.executeCompaction(null, COMPACT, run).get(0);
            var table = reload(catalog);
            var actual = table.latestSnapshot().orElseThrow();
            published = actual.id();
            assertThat(published).isEqualTo(source + 1);
            assertThat(actual.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
            assertThat(result.getString("compaction_observation")).isEqualTo("COMMITTED");
            assertThat(result.getLong("committed_snapshot_id")).isEqualTo(published);
            assertThat(result.getLong("planned_buckets")).isEqualTo(planned);
            inputFiles = result.getLong("files_compacted");
            outputFiles = result.getLong("files_produced");
            assertThat(inputFiles).isGreaterThanOrEqualTo(5);
            assertThat(outputFiles).isPositive();
            assertThat(PostponeUtils.getPostponeRowCounts(table, published)).isEmpty();
            assertThat(PostponeUtils.getLevel0Buckets(table, published)).isEmpty();
            assertThat(PostponeUtils.getKnownNumBuckets(table, published).values())
                    .containsExactlyInAnyOrder(2, 2, 3, 4);
            assertThat(rows(table)).containsOnlyKeys(1L);
            assertThat(rows(table.copy(Map.of("scan.snapshot-id", Long.toString(source))))).isEqualTo(FIXED_SOURCE);
            assertThat(rows(table.copy(Map.of("scan.snapshot-id", Long.toString(published))))).isEqualTo(EXPECTED);
            assertThat(PostponeUtils.getPostponeRowCounts(table, source).values()).containsExactlyInAnyOrder(4L, 1L, 1L);
        }

        try (var catalog = catalogs.get(); var registry = new PaimonSplitRegistry()) {
            appendRaw(reload(catalog), List.of(row(6, "later-west", 1, "west")));
            var later = reload(catalog).latestSnapshot().orElseThrow();
            var replay = new PaimonMetadata(catalog, "postpone", registry).executeCompaction(null, COMPACT, run).get(0);
            assertThat(replay.getString("compaction_observation")).isEqualTo("COMMITTED");
            assertThat(replay.getLong("committed_snapshot_id")).isEqualTo(published);
            assertThat(replay.getLong("planned_buckets")).isEqualTo(planned);
            assertThat(replay.getLong("files_compacted")).isEqualTo(inputFiles);
            assertThat(replay.getLong("files_produced")).isEqualTo(outputFiles);
            var current = reload(catalog);
            assertThat(current.latestSnapshot().orElseThrow().uuid()).isEqualTo(later.uuid());
            assertThat(PostponeUtils.getPostponeRowCounts(current, later.id()).values()).containsExactly(1L);
            assertThat(rows(current.copy(Map.of("scan.snapshot-id", Long.toString(published))))).isEqualTo(EXPECTED);
        }
    }

    private static int plannedBuckets(FileStoreTable table, long snapshot, List<GenericRow> raw) {
        // Use the original raw partitions for the SDK's snapshot-bound routing.
        var partitions = table.newSnapshotReader().withSnapshot(snapshot).withBucket(BucketMode.POSTPONE_BUCKET)
                .partitions();
        var router = PostponeUtils.createPostponeBucketRouter(table, snapshot, partitions);
        var extractor = table.createRowKeyExtractor();
        Set<Bucket> buckets = new LinkedHashSet<>();
        for (var fixed : PostponeUtils.getLevel0Buckets(table, snapshot)) {
            buckets.add(new Bucket(fixed.partition().copy(), fixed.bucket()));
        }
        for (var row : raw) {
            extractor.setRecord(row);
            var partition = extractor.partition().copy();
            buckets.add(new Bucket(partition, router.bucket(partition, row)));
        }
        return buckets.size();
    }

    private record Bucket(BinaryRow partition, int bucket) {}

    private record Value(String value, long sequence, String region) {}

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static GenericRow row(long id, String value, long seq, String region) {
        return GenericRow.of(id, BinaryString.fromString(value), seq, BinaryString.fromString(region));
    }

    private static void appendRaw(FileStoreTable table, List<GenericRow> rows) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            for (var row : rows) writer.write(row);
            commit.commit(writer.prepareCommit());
        }
    }

    private static int physicalBucket(FileStoreTable table, GenericRow row, int total) {
        var extractor = table.createRowKeyExtractor();
        extractor.setRecord(row);
        var partition = extractor.partition().copy();
        var router = PostponeUtils.createPostponeBucketRouter(table, Map.of(partition, total));
        return router.bucket(partition, row);
    }

    private static void appendFixed(FileStoreTable table, GenericRow row, int total) throws Exception {
        var extractor = table.createRowKeyExtractor();
        extractor.setRecord(row);
        var partition = extractor.partition().copy();
        var router = PostponeUtils.createPostponeBucketRouter(table, Map.of(partition, total));
        var builder = table.newPostponeFixedBucketWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.writeAndReturn(row, router.bucket(partition, row), total);
            commit.commit(writer.prepareCommit());
        }
    }

    private static Map<Long, Value> rows(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        Map<Long, Value> result = new HashMap<>();
        try (var iterator = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (iterator.hasNext()) {
                var row = iterator.next();
                assertThat(row.getRowKind()).isEqualTo(RowKind.INSERT);
                assertThat(result.put(row.getLong(0),
                        new Value(row.getString(1).toString(), row.getLong(2), row.getString(3).toString()))).isNull();
            }
        }
        return result;
    }
}
