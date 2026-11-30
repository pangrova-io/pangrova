package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.nio.file.Files;
import java.util.List;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonAppendManifestClosureTest {
    @TempDir java.nio.file.Path directory;
    private final PaimonAppendManifestClosure.Budget standard =
            new PaimonAppendManifestClosure.Budget(16_000_000, 20, 100, 100, 100_000);

    @Test
    void followsAnExactEarlierSnapshotThroughSdkManifestsWithoutListingOrNewerData() throws Exception {
        var io = new LocalFileIO();
        try (var catalog = new FileSystemCatalog(io, new Path(directory.toString()))) {
            var table = table(catalog);
            append(table, 10);
            var first = table.snapshotManager().latestSnapshot();
            append(table, 20);
            var second = table.snapshotManager().latestSnapshot();
            var firstPaths = walk(table, first, io, standard);
            var secondPaths = walk(table, second, io, standard);
            assertThat(firstPaths).extracting(CatalogObjectMembership.Required::uri).isSorted().doesNotHaveDuplicates();
            var firstFiles = firstPaths.stream().filter(x -> x.uri().endsWith(".parquet")).toList();
            var secondFiles = secondPaths.stream().filter(x -> x.uri().endsWith(".parquet")).toList();
            assertThat(firstFiles).hasSize(1);
            assertThat(secondFiles).hasSize(2).containsAll(firstFiles);
            for (var required : secondPaths) {
                java.nio.file.Path file = java.nio.file.Path.of(required.uri());
                assertThat(Files.isRegularFile(file)).isTrue();
                if (required.expectedBytes() >= 0) assertThat(Files.size(file)).isEqualTo(required.expectedBytes());
            }
            String oldMarker = firstPaths.stream().filter(x -> x.uri().contains("/manifest/manifest-")
                    && !x.uri().contains("/manifest/manifest-list-")).findFirst().orElseThrow().uri();
            Files.write(java.nio.file.Path.of(oldMarker), new byte[]{42});
            assertThatThrownBy(() -> walk(table, first, io, standard)).hasMessageContaining("stored length");
        }
    }

    @Test
    void failsClosedOnDifferentReaderAndEveryBudgetWithoutInventingAWholeTableFallback() throws Exception {
        var io = new LocalFileIO();
        try (var catalog = new FileSystemCatalog(io, new Path(directory.toString()))) {
            var t = table(catalog);
            append(t, 10);
            var s = t.snapshotManager().latestSnapshot();
            assertThatThrownBy(() -> walk(t, s, new LocalFileIO(), standard)).isInstanceOf(IllegalArgumentException.class);
            for (var low : List.of(new PaimonAppendManifestClosure.Budget(1, 20, 100, 100, 100_000),
                    new PaimonAppendManifestClosure.Budget(16_000_000, 1, 100, 100, 100_000),
                    new PaimonAppendManifestClosure.Budget(16_000_000, 20, 1, 100, 100_000),
                    new PaimonAppendManifestClosure.Budget(16_000_000, 20, 100, 1, 100_000),
                    new PaimonAppendManifestClosure.Budget(16_000_000, 20, 100, 100, 1))) {
                assertThatThrownBy(() -> walk(t, s, io, low)).isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Test
    void aCallerCannotDisableBudgetChecksWithEffectivelyUnlimitedValues() {
        assertThatThrownBy(() -> new PaimonAppendManifestClosure.Budget(Long.MAX_VALUE, Integer.MAX_VALUE,
                Integer.MAX_VALUE, Integer.MAX_VALUE, Long.MAX_VALUE)).isInstanceOf(IllegalArgumentException.class);
    }

    private static List<CatalogObjectMembership.Required> walk(FileStoreTable t, org.apache.paimon.Snapshot s,
            LocalFileIO io, PaimonAppendManifestClosure.Budget budget) throws Exception {
        var selection = PaimonAppendManifestClosure.inspect(t, s, io, budget);
        Iterable<CatalogObjectMembership.Required> rows = () -> selection;
        return StreamSupport.stream(rows.spliterator(), false).toList();
    }

    static FileStoreTable table(FileSystemCatalog catalog) throws Exception {
        catalog.createDatabase("db", true);
        var id = Identifier.create("db", "events");
        catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT()).option("bucket", "-1")
                .option("file.format", "parquet").option("manifest.merge-min-count", "1000").build(), false);
        return (FileStoreTable) catalog.getTable(id);
    }

    static void append(FileStoreTable t, long value) throws Exception {
        var builder = t.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(GenericRow.of(value));
            commit.commit(writer.prepareCommit());
        }
    }
}
