package org.pangrova.connector.paimon.index;

import org.apache.paimon.CoreOptions;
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
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.SnapshotFileDelta;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** The real SDK delta remains exact when the production cache cannot retain its metadata. */
class PaimonIndexDeltaCacheIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "items");

    @TempDir java.nio.file.Path directory;

    @Test
    void actualSdkDeltaWeightBoundsResidenceWithoutChangingResults() throws Exception {
        var warehouse = new Path(directory.resolve("warehouse").toString());
        verify(directory, () -> new FileSystemCatalog(new LocalFileIO(), warehouse));
    }

    static void verify(java.nio.file.Path directory, Supplier<Catalog> catalogs) throws Exception {
        long first;
        long second;
        long third;
        long fourth;
        try (var catalog = catalogs.get()) {
            catalog.createDatabase("db", true);
            catalog.createTable(TABLE, Schema.newBuilder().column("region", DataTypes.STRING())
                    .column("id", DataTypes.BIGINT()).partitionKeys("region")
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option(CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), "false")
                    .option("manifest.merge-min-count", "1000").build(), false);
            append(reload(catalog), directory, 1, 2);
            first = reload(catalog).snapshotManager().latestSnapshot().id();
            append(reload(catalog), directory, 2, 24);
            second = reload(catalog).snapshotManager().latestSnapshot().id();
            append(reload(catalog), directory, 3, 2);
            third = reload(catalog).snapshotManager().latestSnapshot().id();
            write(reload(catalog), directory, 4, 2, true);
            fourth = reload(catalog).snapshotManager().latestSnapshot().id();
        }
        try (var catalog = catalogs.get()) {
            var table = reload(catalog);
            var cache = PaimonSnapshotAwareMetadata.buildDefaultCache();
            var eviction = cache.policy().eviction().orElseThrow();
            assertThat(eviction.isWeighted()).isTrue();
            assertThat(eviction.getMaximum()).isEqualTo(PaimonSnapshotAwareMetadata.MAXIMUM_WEIGHT);
            var expectedFirst = SnapshotFileDelta.between(official(table, first), official(table, second));
            var expectedSecond = SnapshotFileDelta.between(official(table, second), official(table, third));
            var expectedThird = SnapshotFileDelta.between(official(table, third), official(table, fourth));
            assertThat(expectedFirst.added()).hasSize(24);
            assertThat(expectedSecond.added()).hasSize(2);
            assertThat(expectedThird.added()).hasSize(2);
            assertThat(expectedThird.removed()).hasSize(28);
            var owner = new PaimonSnapshotAwareMetadata(table, cache);
            String a = Long.toString(first);
            String b = Long.toString(second);
            String c = Long.toString(third);
            String d = Long.toString(fourth);
            assertThat(owner.diffFiles(a, b)).isEqualTo(expectedFirst);
            assertThat(owner.diffFiles(b, c)).isEqualTo(expectedSecond);
            assertThat(owner.diffFiles(c, d)).isEqualTo(expectedThird);
            cache.cleanUp();
            int larger = eviction.weightOf(a + ":" + b).orElseThrow();
            int smaller = eviction.weightOf(b + ":" + c).orElseThrow();
            int removalWeight = eviction.weightOf(c + ":" + d).orElseThrow();
            assertThat(larger).isGreaterThan(smaller);
            assertThat(removalWeight).isGreaterThan(smaller);
            assertThat(eviction.weightedSize()).hasValue((long) larger + smaller + removalWeight);

            // Use a deliberately small budget in the test cache only. The normal large
            // SDK APPEND delta must still be returned in full when it cannot be retained.
            eviction.setMaximum(smaller);
            cache.cleanUp();
            assertThat(cache.getIfPresent(a + ":" + b)).isNull();
            assertThat(cache.getIfPresent(c + ":" + d)).isNull();
            assertThat(owner.diffFiles(a, b)).isEqualTo(expectedFirst);
            assertThat(owner.diffFiles(c, d)).isEqualTo(expectedThird);
            cache.cleanUp();
            assertThat(cache.getIfPresent(a + ":" + b)).isNull();
            assertThat(cache.getIfPresent(c + ":" + d)).isNull();
            assertThat(owner.diffFiles(b, c)).isEqualTo(expectedSecond);
            cache.cleanUp();
            assertThat(eviction.weightedSize().orElseThrow()).isLessThanOrEqualTo(smaller);
            assertThat(cache.estimatedSize()).isLessThanOrEqualTo(1);
        }
    }

    private static Map<String, SnapshotDataFile> official(FileStoreTable table, long version) {
        var view = table.copy(Map.of("scan.snapshot-id", Long.toString(version)));
        var result = new HashMap<String, SnapshotDataFile>();
        for (var split : view.newReadBuilder().newScan().plan().splits()) {
            var data = (DataSplit) split;
            var pathFactory = table.store().pathFactory().createDataFilePathFactory(data.partition(), data.bucket());
            for (var file : data.dataFiles()) {
                String path = pathFactory.toPath(file).toString();
                var observed = new SnapshotDataFile(path, file.rowCount(), file.fileSize(),
                        file.fileFormat().toLowerCase(Locale.ROOT));
                assertThat(result.put(path, observed)).isNull();
            }
        }
        return result;
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static void append(FileStoreTable table, java.nio.file.Path directory,
            long value, int partitions) throws Exception {
        write(table, directory, value, partitions, false);
    }

    private static void write(FileStoreTable table, java.nio.file.Path directory,
            long value, int partitions, boolean overwrite) throws Exception {
        var builder = table.newBatchWriteBuilder();
        if (overwrite) builder = builder.withOverwrite();
        try (var disk = new IOManagerImpl(directory.resolve("spill").toString());
             var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(disk);
            for (int i = 0; i < partitions; i++) {
                writer.write(GenericRow.of(BinaryString.fromString("region-" + i), value));
            }
            commit.commit(writer.prepareCommit());
        }
    }
}
