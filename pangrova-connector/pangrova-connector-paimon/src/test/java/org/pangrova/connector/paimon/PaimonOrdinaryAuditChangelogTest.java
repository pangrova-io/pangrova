package org.pangrova.connector.paimon;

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
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.system.AuditLogTable;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;

import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Exact ordinary selected SDK changelog, including all four row kinds and TIME(3) milliseconds. */
class PaimonOrdinaryAuditChangelogTest {
    private static final Identifier TABLE = Identifier.create("db", "audit");
    private static final SchemaTableName NAME = new SchemaTableName("db", "audit");
    private static final List<String> COLUMNS = List.of("row_kind", "id", "event_time", "value");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("audit"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir java.nio.file.Path directory;

    @Test
    void ordinaryAuditChangelogPreservesExactTimeAndSdkRowKind() throws Exception {
        var warehouse = new Path(directory.resolve("warehouse").toString());
        verify(directory, () -> new FileSystemCatalog(new LocalFileIO(), warehouse));
    }

    static void verify(java.nio.file.Path directory, Supplier<Catalog> catalogs) throws Exception {
        long selectedEnd;
        try (var catalog = catalogs.get()) {
            catalog.createDatabase("db", true);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("event_time", DataTypes.TIME(3)).column("value", DataTypes.STRING())
                    .primaryKey("id").option("bucket", "1").option("file.format", "parquet")
                    .option("changelog-producer", "input").build(), false);
            var table = reload(catalog);
            append(table, directory, row(RowKind.INSERT, 1, 37800123, "old"),
                    row(RowKind.INSERT, 2, 37800456, "delete"));
            long start = reload(catalog).snapshotManager().latestSnapshot().id();
            table = reload(catalog);
            append(table, directory, row(RowKind.UPDATE_BEFORE, 1, 37800123, "old"),
                    row(RowKind.UPDATE_AFTER, 1, 37800789, "new"),
                    row(RowKind.DELETE, 2, 37800456, "delete"), row(RowKind.INSERT, 3, 37800001, "added"));
            selectedEnd = reload(catalog).snapshotManager().latestSnapshot().id();
            catalog.alterTable(TABLE, List.of(
                    SchemaChange.setOption("scan.mode", "incremental"),
                    SchemaChange.setOption("incremental-between", start + "," + selectedEnd),
                    SchemaChange.setOption(CoreOptions.INCREMENTAL_BETWEEN_SCAN_MODE.key(), "changelog")), false);
        }
        try (var reopened = catalogs.get()) {
            var table = reload(reopened);
            var metadata = new PaimonMetadata(reopened, "audit", new PaimonSplitRegistry());
            var selected = metadata.getSystemTable(SESSION, metadata.getTableHandle(SESSION, NAME), "audit_log")
                    .orElseThrow();
            assertThat(selected.columns()).isEqualTo(COLUMNS);
            var rows = selected.rows();
            assertThat(rows).hasSize(4);
            assertThat(rows).extracting(row -> row.getString("event_time")).containsExactlyInAnyOrder(
                    "10:30:00.123", "10:30:00.789", "10:30:00.456", "10:30:00.001");
            var actual = rows.stream().map(row -> new Entry(row.getString("row_kind"),
                    Integer.parseInt(row.getString("id")),
                    Math.toIntExact(LocalTime.parse(row.getString("event_time")).toNanoOfDay() / 1_000_000L),
                    row.getString("value"))).toList();
            assertThat(actual).containsExactlyInAnyOrder(
                    new Entry("UPDATE_BEFORE", 1, 37800123, "old"),
                    new Entry("UPDATE_AFTER", 1, 37800789, "new"),
                    new Entry("DELETE", 2, 37800456, "delete"), new Entry("INSERT", 3, 37800001, "added"));
            assertThat(actual).containsExactlyInAnyOrderElementsOf(official(table));
            assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(selectedEnd);
        }
    }

    private record Entry(String kind, int id, int timeMillis, String value) {}

    private static List<Entry> official(FileStoreTable table) throws Exception {
        var official = new AuditLogTable(table);
        var builder = official.newReadBuilder().withProjection(official.rowType().getFieldIndices(
                List.of("rowkind", "id", "event_time", "value")));
        var expected = new ArrayList<Entry>();
        try (var reader = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                expected.add(new Entry(RowKind.fromShortString(row.getString(0).toString()).name(),
                        row.getInt(1), row.getInt(2), row.getString(3).toString()));
            }
        }
        return expected;
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static GenericRow row(RowKind kind, int id, int millis, String value) {
        return GenericRow.ofKind(kind, id, millis, BinaryString.fromString(value));
    }

    private static void append(FileStoreTable table, java.nio.file.Path directory, GenericRow... values)
            throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var disk = new IOManagerImpl(directory.resolve("spill").toString());
             var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(disk);
            for (var row : values) writer.write(row);
            commit.commit(writer.prepareCommit());
        }
    }
}
