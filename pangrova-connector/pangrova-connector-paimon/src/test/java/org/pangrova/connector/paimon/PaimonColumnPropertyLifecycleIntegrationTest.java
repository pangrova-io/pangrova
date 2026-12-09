package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.FileStoreTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.types.ArrayType;
import org.pangrova.types.Type;
import org.pangrova.types.VectorType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.enums.VectorElementType;
import org.pangrova.types.mapping.PangrovaTypeConverter;
import org.pangrova.types.primitive.VarcharType;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** SDK field IDs and logical column options follow the same ordinary schema lifecycle. */
class PaimonColumnPropertyLifecycleIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "column_lifecycle");
    private static final SchemaTableName NAME = new SchemaTableName("db", "column_lifecycle");
    private static final ArrayType LABELS = new ArrayType(VarcharType.UNBOUNDED);
    private static final ArrayType FLOATS = new ArrayType(PangrovaTypeConverter.toType(PangrovaType.FLOAT));
    private static final VectorType VECTOR = new VectorType(3, VectorElementType.FLOAT);
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metadata"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
    };

    @TempDir java.nio.file.Path directory;

    @Test
    void ordinaryRenameDropAndReusePreserveCurrentAndFrozenLogicalColumns() throws Exception {
        verify(() -> new FileSystemCatalog(new LocalFileIO(), new Path(directory.resolve("warehouse").toString())));
    }

    static void verify(Supplier<Catalog> catalogs) throws Exception {
        long originalSnapshot;
        long renamedSnapshot;
        int vectorField;
        int variantField;
        try (var catalog = catalogs.get(); var registry = new PaimonSplitRegistry()) {
            catalog.createDatabase("db", true);
            var metadata = new PaimonMetadata(catalog, "metadata", registry);
            var declarations = List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
                    column("labels", PangrovaType.ARRAY, LABELS),
                    column("embedding", PangrovaType.VECTOR, VECTOR),
                    new ConnectorTableMetadata.Column("variant", PangrovaType.VARIANT));
            metadata.createTable(SESSION, new ConnectorTableMetadata(NAME,
                    declarations.stream().map(ConnectorTableMetadata.Column::name).toList(), declarations,
                    Map.of("bucket", "-1", "file.format", "parquet", "pangrova.array.element.labels", "VARCHAR")));
            var original = reload(catalog);
            assertThat(original.options()).containsEntry("pangrova.array.element.labels", "VARCHAR")
                    .containsEntry("pangrova.vector.dimension.embedding", "3")
                    .containsEntry("pangrova.variant.column.variant", "true");
            append(original, row(1L));
            original = reload(catalog);
            originalSnapshot = original.latestSnapshot().orElseThrow().id();
            vectorField = original.rowType().getField("embedding").id();
            variantField = original.rowType().getField("variant").id();
            long schema = original.schema().id();
            metadata.renameColumn(SESSION, metadata.getTableHandle(SESSION, NAME), "labels", "tags");
            assertThat(reload(catalog).schema().id()).isEqualTo(schema + 1);
            metadata.renameColumn(SESSION, metadata.getTableHandle(SESSION, NAME), "embedding", "features");
            assertThat(reload(catalog).schema().id()).isEqualTo(schema + 2);
            metadata.renameColumn(SESSION, metadata.getTableHandle(SESSION, NAME), "variant", "payload");
            var renamed = reload(catalog);
            assertThat(renamed.schema().id()).isEqualTo(schema + 3);
            assertThat(renamed.options()).containsEntry("pangrova.array.element.tags", "VARCHAR")
                    .containsEntry("pangrova.vector.dimension.features", "3")
                    .containsEntry("pangrova.variant.column.payload", "true")
                    .doesNotContainKeys("pangrova.array.element.labels", "pangrova.vector.dimension.embedding",
                            "pangrova.variant.column.variant");
            assertThat(renamed.rowType().getField("features").id()).isEqualTo(vectorField);
            assertThat(renamed.rowType().getField("payload").id()).isEqualTo(variantField);
            assertLogical(metadata.getTableMetadata(SESSION, metadata.getTableHandle(SESSION, NAME)),
                    "tags", "features", "payload");
            append(renamed, row(2L));
            renamedSnapshot = reload(catalog).latestSnapshot().orElseThrow().id();

            long beforeDrop = reload(catalog).schema().id();
            metadata.dropColumn(SESSION, metadata.getTableHandle(SESSION, NAME), "tags");
            metadata.dropColumn(SESSION, metadata.getTableHandle(SESSION, NAME), "features");
            metadata.dropColumn(SESSION, metadata.getTableHandle(SESSION, NAME), "payload");
            var dropped = reload(catalog);
            assertThat(dropped.schema().id()).isEqualTo(beforeDrop + 3);
            assertThat(dropped.options()).doesNotContainKeys("pangrova.array.element.tags",
                    "pangrova.vector.dimension.features", "pangrova.variant.column.payload");
            metadata.addColumn(SESSION, metadata.getTableHandle(SESSION, NAME),
                    column("features", PangrovaType.ARRAY, FLOATS),
                    Map.of("pangrova.array.element.features", "FLOAT"), null);
            metadata.addColumn(SESSION, metadata.getTableHandle(SESSION, NAME),
                    column("payload", PangrovaType.VARCHAR, VarcharType.UNBOUNDED), Map.of(), null);
        }
        try (var catalog = catalogs.get(); var registry = new PaimonSplitRegistry()) {
            var current = reload(catalog);
            assertThat(current.rowType().getField("features").id()).isGreaterThan(vectorField);
            assertThat(current.rowType().getField("payload").id()).isGreaterThan(variantField);
            assertThat(current.options()).containsEntry("pangrova.array.element.features", "FLOAT")
                    .doesNotContainKeys("pangrova.vector.dimension.features", "pangrova.variant.column.payload");
            var metadata = new PaimonMetadata(catalog, "metadata", registry);
            var selector = (PaimonTableHandle) metadata.getTableHandle(SESSION, NAME);
            var currentSelection = metadata.bindRead(SESSION, selector);
            assertThat(currentSelection.declaration().metadata().typedColumns())
                    .extracting(ConnectorTableMetadata.Column::type)
                    .containsExactly(PangrovaType.BIGINT, PangrovaType.ARRAY, PangrovaType.VARCHAR);
            var currentView = PaimonSnapshotScanView.open(current, (PaimonTableHandle) currentSelection.handle(),
                    current.latestSnapshot().orElseThrow());
            var builder = currentView.newReadBuilder();
            int seen = 0;
            try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
                while (rows.hasNext()) {
                    var row = rows.next();
                    assertThat(row.isNullAt(1)).isTrue();
                    assertThat(row.isNullAt(2)).isTrue();
                    seen++;
                }
            }
            assertThat(seen).isEqualTo(2);
            verifyHistory(metadata, selector, current, originalSnapshot, "labels", "embedding", "variant", 1);
            verifyHistory(metadata, selector, current, renamedSnapshot, "tags", "features", "payload", 2);
        }
    }

    private static ConnectorTableMetadata.Column column(String name, PangrovaType type, Type declared) {
        return new ConnectorTableMetadata.Column(name, type, OptionalInt.empty(), declared);
    }

    private static void verifyHistory(PaimonMetadata metadata, PaimonTableHandle selector, FileStoreTable table,
            long snapshot, String array, String vector, String variant, int count) throws Exception {
        var selection = metadata.bindRead(SESSION, selector.withTimeTravelSnapshot(Long.toString(snapshot)));
        assertLogical(selection.declaration().metadata(), array, vector, variant);
        var view = PaimonSnapshotScanView.open(table, (PaimonTableHandle) selection.handle(),
                table.snapshotManager().snapshot(snapshot));
        assertThat(view.options()).containsEntry("pangrova.array.element." + array, "VARCHAR")
                .containsEntry("pangrova.vector.dimension." + vector, "3")
                .containsEntry("pangrova.variant.column." + variant, "true")
                .doesNotContainKey("pangrova.array.element.features");
        var builder = view.newReadBuilder();
        int observed = 0;
        try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                assertThat(row.getArray(1).getString(0).toString()).isEqualTo("tag");
                assertThat(row.getArray(2).toFloatArray()).containsExactly(1.0f, 2.0f, 3.0f);
                assertThat(row.getString(3).toString()).isEqualTo("{\"label\":\"value\"}");
                observed++;
            }
        }
        assertThat(observed).isEqualTo(count);
        metadata.validateReadBinding(SESSION, selection);
    }

    private static void assertLogical(ConnectorTableMetadata declaration, String array, String vector,
            String variant) {
        assertThat(declaration.columns()).containsExactly("id", array, vector, variant);
        assertThat(declaration.typedColumns()).extracting(ConnectorTableMetadata.Column::type)
                .containsExactly(PangrovaType.BIGINT, PangrovaType.ARRAY, PangrovaType.VECTOR, PangrovaType.VARIANT);
        assertThat(declaration.typedColumns().get(2).parameterizedType()).isEqualTo(VECTOR);
    }

    private static GenericRow row(long id) {
        return GenericRow.of(id, new GenericArray(new Object[]{BinaryString.fromString("tag")}),
                new GenericArray(new float[]{1.0f, 2.0f, 3.0f}), BinaryString.fromString("{\"label\":\"value\"}"));
    }

    private static void append(FileStoreTable table, GenericRow row) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(row);
            commit.commit(writer.prepareCommit());
        }
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }
}
