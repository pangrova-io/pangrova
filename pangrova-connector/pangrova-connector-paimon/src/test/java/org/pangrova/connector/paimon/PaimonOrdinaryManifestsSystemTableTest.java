package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
import org.apache.paimon.table.system.ManifestsTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Real official SDK ordinary MANIFESTS includes base and delta at the selected snapshot. */
class PaimonOrdinaryManifestsSystemTableTest {
    private static final Identifier TABLE = Identifier.create("db", "items");
    private static final SchemaTableName NAME = new SchemaTableName("db", "items");
    private static final List<String> COLUMNS = List.of("file_name", "file_size", "num_added_files", "num_deleted_files");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("manifests"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir java.nio.file.Path directory;

    @Test
    void ordinaryConnectorManifestsFollowsOfficialCurrentAndHistoricalInventory() throws Exception {
        var warehouse = new Path(directory.resolve("warehouse").toString());
        verify(directory, () -> new FileSystemCatalog(new LocalFileIO(), warehouse));
    }

    static void verify(java.nio.file.Path directory, Supplier<Catalog> catalogs) throws Exception {
        long firstSnapshot;
        long latestSnapshot;
        List<Entry> original;
        try (var catalog = catalogs.get()) {
            catalog.createDatabase("db", true);
            catalog.createTable(TABLE, Schema.newBuilder().column("region", DataTypes.STRING())
                    .column("id", DataTypes.BIGINT()).partitionKeys("region")
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("manifest.merge-min-count", "1000").build(), false);
            append(reload(catalog), directory, 1);
            var first = reload(catalog);
            firstSnapshot = first.snapshotManager().latestSnapshot().id();
            original = compare(catalog, first);
            assertThat(original).isNotEmpty();
            append(reload(catalog), directory, 2);
            append(reload(catalog), directory, 3);
            var current = reload(catalog);
            var latest = current.snapshotManager().latestSnapshot();
            latestSnapshot = latest.id();
            int deltaCount = current.store().manifestListFactory().create().readDeltaManifests(latest).size();
            var currentRows = compare(catalog, current);
            assertThat(currentRows.size()).isGreaterThan(deltaCount).isGreaterThan(original.size());
            assertThat(current.snapshotManager().latestSnapshot().id()).isEqualTo(latestSnapshot);
            catalog.alterTable(TABLE, SchemaChange.setOption("scan.snapshot-id", Long.toString(firstSnapshot)), false);
        }
        try (var reopened = catalogs.get()) {
            var table = reload(reopened);
            assertThat(TimeTravelUtil.tryTravelOrLatest(table).id()).isEqualTo(firstSnapshot);
            assertThat(compare(reopened, table)).containsExactlyInAnyOrderElementsOf(original);
            assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(latestSnapshot);
        }
    }

    private record Entry(String file, long bytes, long added, long deleted) {}

    private static List<Entry> compare(Catalog catalog, FileStoreTable table) throws Exception {
        var metadata = new PaimonMetadata(catalog, "manifests", new PaimonSplitRegistry());
        var system = metadata.getSystemTable(SESSION, metadata.getTableHandle(SESSION, NAME), "manifests")
                .orElseThrow();
        assertThat(system.columns()).isEqualTo(COLUMNS);
        var actual = system.rows().stream().map(row -> new Entry(row.getString("file_name"),
                row.getLong("file_size"), row.getLong("num_added_files"), row.getLong("num_deleted_files"))).toList();
        var official = new ManifestsTable(table);
        var builder = official.newReadBuilder().withProjection(official.rowType().getFieldIndices(COLUMNS));
        var expected = new ArrayList<Entry>();
        try (var reader = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                expected.add(new Entry(row.getString(0).toString(), row.getLong(1), row.getLong(2), row.getLong(3)));
            }
        }
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
        return actual;
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static void append(FileStoreTable table, java.nio.file.Path directory, long value) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var disk = new IOManagerImpl(directory.resolve("spill").toString());
             var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(disk);
            for (String region : List.of("east", "west")) {
                writer.write(GenericRow.of(BinaryString.fromString(region), value));
            }
            commit.commit(writer.prepareCommit());
        }
    }
}
