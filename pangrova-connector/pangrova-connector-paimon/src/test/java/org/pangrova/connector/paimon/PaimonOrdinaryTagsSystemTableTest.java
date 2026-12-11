package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.system.TagsTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Real tag metadata distinguishes snapshot commit time from each independently created tag. */
class PaimonOrdinaryTagsSystemTableTest {
    private static final Identifier TABLE = Identifier.create("db", "items");
    private static final SchemaTableName NAME = new SchemaTableName("db", "items");
    private static final List<String> COLUMNS = List.of("tag_name", "snapshot_id", "create_time");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("tags"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir java.nio.file.Path directory;

    @Test
    void ordinaryTagsUsesActualSdkCreationTimesAndPreservesUnknown() throws Exception {
        var warehouse = new Path(directory.resolve("warehouse").toString());
        verify(directory, () -> new FileSystemCatalog(new LocalFileIO(), warehouse));
    }

    static void verify(java.nio.file.Path directory, Supplier<Catalog> catalogs) throws Exception {
        long selected;
        long current;
        try (var catalog = catalogs.get()) {
            catalog.createDatabase("db", true);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .option("bucket", "-1").option("file.format", "parquet").build(), false);
            append(reload(catalog), directory, 1L);
            var first = reload(catalog);
            selected = first.snapshotManager().latestSnapshot().id();
            append(first, directory, 2L);
            var head = reload(catalog);
            current = head.snapshotManager().latestSnapshot().id();
            head.createTag("permanent", selected);
            head.createTag("retained-day", selected, Duration.ofDays(1));
            head.createTag("retained-week", selected, Duration.ofDays(7));
        }
        try (var reopened = catalogs.get()) {
            var table = reload(reopened);
            var permanent = table.tagManager().getOrThrow("permanent");
            var day = table.tagManager().getOrThrow("retained-day");
            var week = table.tagManager().getOrThrow("retained-week");
            assertThat(permanent.getTagCreateTime()).isNull();
            assertThat(day.getTagCreateTime()).isNotNull();
            assertThat(week.getTagCreateTime()).isNotNull();
            var metadata = new PaimonMetadata(reopened, "tags", new PaimonSplitRegistry());
            assertThat(metadata.resolveRefSnapshotId(SESSION, NAME, "TAG", "permanent")).hasValue(selected);
            assertThat(metadata.resolveRefSnapshotId(SESSION, NAME, "TAG", "retained-day")).hasValue(selected);
            assertThat(metadata.resolveRefSnapshotId(SESSION, NAME, "TAG", "retained-week")).hasValue(selected);
            assertThat(metadata.resolveRefSnapshotId(SESSION, NAME, "TAG", "missing")).isEmpty();
            var system = metadata.getSystemTable(SESSION, metadata.getTableHandle(SESSION, NAME), "tags")
                    .orElseThrow();
            assertThat(system.columns()).isEqualTo(COLUMNS);
            var actual = system.rows().stream().map(row -> new Entry(row.getString("tag_name"),
                    row.getLong("snapshot_id"), row.getLong("create_time"))).toList();
            assertThat(actual).containsExactlyInAnyOrder(
                    new Entry("permanent", selected, null),
                    new Entry("retained-day", selected, Timestamp.fromLocalDateTime(day.getTagCreateTime()).getMillisecond()),
                    new Entry("retained-week", selected,
                            Timestamp.fromLocalDateTime(week.getTagCreateTime()).getMillisecond()));
            assertThat(actual).containsExactlyInAnyOrderElementsOf(official(table));
            assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(current);
        }
    }

    private record Entry(String name, long snapshot, Long createdMillis) {}

    private static List<Entry> official(FileStoreTable table) throws Exception {
        var official = new TagsTable(table);
        var builder = official.newReadBuilder().withProjection(official.rowType().getFieldIndices(COLUMNS));
        var expected = new ArrayList<Entry>();
        try (var reader = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                Long time = row.isNullAt(2) ? null : row.getTimestamp(2, 3).getMillisecond();
                expected.add(new Entry(row.getString(0).toString(), row.getLong(1), time));
            }
        }
        return expected;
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
            writer.write(GenericRow.of(value));
            commit.commit(writer.prepareCommit());
        }
    }
}
