package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.system.SchemasTable;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.JsonSerdeUtil;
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

/** Actual schema evolution and valid SDK JSON for the ordinary four-column schema history view. */
class PaimonOrdinarySchemasSystemTableTest {
    private static final Identifier TABLE = Identifier.create("db", "items");
    private static final SchemaTableName NAME = new SchemaTableName("db", "items");
    private static final List<String> COLUMNS = List.of("schema_id", "fields", "partition_keys", "primary_keys");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("schemas"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir java.nio.file.Path directory;

    @Test
    void ordinarySchemaHistoryMatchesOfficialNestedJsonAfterActualEvolution() throws Exception {
        var warehouse = new Path(directory.resolve("warehouse").toString());
        verify(() -> new FileSystemCatalog(new LocalFileIO(), warehouse));
    }

    static void verify(Supplier<Catalog> catalogs) throws Exception {
        try (var catalog = catalogs.get()) {
            catalog.createDatabase("db", true);
            catalog.createTable(TABLE, Schema.newBuilder().column("区域", DataTypes.STRING())
                    .column("id", DataTypes.BIGINT())
                    .column("payload", DataTypes.ROW(DataTypes.FIELD(0, "camera label", DataTypes.STRING()),
                            DataTypes.FIELD(1, "frame", DataTypes.BIGINT())))
                    .partitionKeys("区域").primaryKey("区域", "id")
                    .option("bucket", "2").option("file.format", "parquet").build(), false);
            catalog.alterTable(TABLE, SchemaChange.addColumn("score", DataTypes.DECIMAL(12, 4)), false);
            catalog.alterTable(TABLE, SchemaChange.renameColumn("payload", "media"), false);
        }
        try (var reopened = catalogs.get()) {
            var table = (FileStoreTable) reopened.getTable(TABLE);
            var metadata = new PaimonMetadata(reopened, "schemas", new PaimonSplitRegistry());
            var selected = metadata.getSystemTable(SESSION, metadata.getTableHandle(SESSION, NAME), "schemas")
                    .orElseThrow();
            assertThat(selected.columns()).isEqualTo(COLUMNS);
            var actual = selected.rows().stream().map(row -> new Entry(row.getLong("schema_id"),
                    row.getString("fields"), row.getString("partition_keys"), row.getString("primary_keys"))).toList();
            assertThat(actual).hasSize(3).containsExactlyInAnyOrderElementsOf(official(table));
            assertThat(actual).allSatisfy(row -> {
                assertThat(JsonSerdeUtil.fromJson(row.fields(), Object[].class)).isNotEmpty();
                assertThat(JsonSerdeUtil.fromJson(row.partitionKeys(), String[].class)).containsExactly("区域");
                assertThat(JsonSerdeUtil.fromJson(row.primaryKeys(), String[].class)).containsExactly("区域", "id");
                assertThat(row.fields()).contains("camera label", "frame");
            });
            assertThat(actual.stream().filter(row -> row.schema() == 0)).singleElement()
                    .satisfies(row -> assertThat(row.fields()).contains("payload").doesNotContain("score"));
            assertThat(actual.stream().filter(row -> row.schema() == 2)).singleElement()
                    .satisfies(row -> assertThat(row.fields()).contains("media", "score").doesNotContain("payload"));
        }
    }

    private record Entry(long schema, String fields, String partitionKeys, String primaryKeys) {}

    private static List<Entry> official(FileStoreTable table) throws Exception {
        var official = new SchemasTable(table);
        var builder = official.newReadBuilder().withProjection(official.rowType().getFieldIndices(COLUMNS));
        var expected = new ArrayList<Entry>();
        try (var reader = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                expected.add(new Entry(row.getLong(0), row.getString(1).toString(),
                        row.getString(2).toString(), row.getString(3).toString()));
            }
        }
        return expected;
    }
}
