package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.scan.PaimonPartitionExtractor;
import org.pangrova.types.ArrayType;
import org.pangrova.types.MapType;
import org.pangrova.types.RowField;
import org.pangrova.types.RowType;
import org.pangrova.types.Type;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;
import org.pangrova.types.primitive.DecimalType;
import org.pangrova.types.primitive.VarcharType;

import java.math.BigDecimal;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** CREATE and ordinary ALTER must preserve the same exact SDK declaration and historical reads. */
class PaimonTypedAddColumnIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "typed_add");
    private static final SchemaTableName NAME = new SchemaTableName("db", "typed_add");
    private static final DecimalType DECIMAL = new DecimalType(16, 4);
    private static final VarcharType TEXT = new VarcharType(12);
    private static final Type LONG = PangrovaTypeConverter.toType(PangrovaType.BIGINT);
    private static final ArrayType ARRAY = new ArrayType(TEXT);
    private static final MapType MAP = new MapType(TEXT, LONG);
    private static final RowType STRUCT = new RowType(List.of(
            new RowField("amount", DECIMAL), new RowField("caption", TEXT)));
    private static final List<ConnectorTableMetadata.Column> DECLARATIONS = List.of(
            column("amount", PangrovaType.DECIMAL, DECIMAL), column("label", PangrovaType.VARCHAR, TEXT),
            column("labels", PangrovaType.ARRAY, ARRAY), column("attributes", PangrovaType.MAP, MAP),
            column("record", PangrovaType.STRUCT, STRUCT));
    private static final BigDecimal AMOUNT = new BigDecimal("12.3456");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metadata"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
    };

    @TempDir java.nio.file.Path directory;

    @Test
    void ordinaryAddPreservesScalarAndNestedTypesAcrossPhysicalSchemaRevisions() throws Exception {
        var warehouse = new Path(directory.resolve("warehouse").toString());
        verify(() -> new FileSystemCatalog(new LocalFileIO(), warehouse));
    }

    static void verify(Supplier<Catalog> catalogs) throws Exception {
        long historical;
        long sourceSchema;
        try (var catalog = catalogs.get(); var registry = new PaimonSplitRegistry()) {
            catalog.createDatabase("db", true);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .option("bucket", "-1").option("file.format", "parquet").build(), false);
            append(reload(catalog), GenericRow.of(1L));
            var original = reload(catalog);
            historical = original.latestSnapshot().orElseThrow().id();
            sourceSchema = original.schema().id();
            var metadata = new PaimonMetadata(catalog, "metadata", registry);
            long schema = sourceSchema;
            for (var column : DECLARATIONS) {
                var properties = column.type() == PangrovaType.ARRAY
                        ? Map.of("pangrova.array.element.labels", "VARCHAR(12)") : Map.<String, String>of();
                metadata.addColumn(SESSION, metadata.getTableHandle(SESSION, NAME), column, properties, null);
                var current = reload(catalog);
                assertThat(current.schema().id()).isEqualTo(++schema);
                assertThat(current.latestSnapshot().orElseThrow().id()).isEqualTo(historical);
            }
            var table = reload(catalog);
            assertThat(table.options()).containsEntry("pangrova.array.element.labels", "VARCHAR(12)");
            assertThat(table.schema().nameToFieldMap().get("id").id())
                    .isEqualTo(original.schema().nameToFieldMap().get("id").id());
            Set<Integer> ids = new HashSet<>();
            table.rowType().collectFieldIds(ids);
            assertThat(ids).hasSize(8); // six top-level and two nested fields, all distinct
            verifyOldOnly(table);
            append(table, GenericRow.of(2L, Decimal.fromBigDecimal(AMOUNT, 16, 4),
                    BinaryString.fromString("label"), new GenericArray(new Object[]{BinaryString.fromString("tag")}),
                    new GenericMap(Map.of(BinaryString.fromString("key"), 99L)),
                    GenericRow.of(Decimal.fromBigDecimal(AMOUNT, 16, 4), BinaryString.fromString("caption"))));
        }
        try (var catalog = catalogs.get(); var registry = new PaimonSplitRegistry()) {
            var table = reload(catalog);
            var metadata = new PaimonMetadata(catalog, "metadata", registry);
            var selector = (PaimonTableHandle) metadata.getTableHandle(SESSION, NAME);
            var selection = metadata.bindRead(SESSION, selector);
            assertThat(selection.declaration().metadata().typedColumns().subList(1, 6))
                    .extracting(ConnectorTableMetadata.Column::parameterizedType)
                    .containsExactlyElementsOf(DECLARATIONS.stream()
                            .map(ConnectorTableMetadata.Column::parameterizedType).toList());
            assertThat(selection.declaration().metadata().columns())
                    .containsExactly("id", "amount", "label", "labels", "attributes", "record");
            var selected = PaimonSnapshotScanView.open(table, (PaimonTableHandle) selection.handle(),
                    table.latestSnapshot().orElseThrow());
            verifyBothRows(selected);
            metadata.validateReadBinding(SESSION, selection);

            var files = selected.newReadBuilder().newScan().plan().splits().stream()
                    .map(DataSplit.class::cast).flatMap(split -> split.dataFiles().stream()).toList();
            assertThat(files).hasSize(2);
            var originalFile = files.stream().filter(file -> file.schemaId() == sourceSchema).findFirst().orElseThrow();
            var evolution = new PaimonPartitionExtractor.SchemaEvolution(selected);
            assertThat(evolution.forSource(originalFile.schemaId(), originalFile.fileFormat()).columnMappings())
                    .filteredOn(mapping -> !mapping.targetName().equals("id"))
                    .hasSize(5).allSatisfy(mapping -> assertThat(mapping.sourceFieldId()).isEqualTo(-1));
            var currentFile = files.stream().filter(file -> file.schemaId() != sourceSchema).findFirst().orElseThrow();
            assertThat(evolution.forSource(currentFile.schemaId(), currentFile.fileFormat()).columnMappings())
                    .hasSize(6).allSatisfy(mapping -> assertThat(mapping.sourceFieldId())
                            .isEqualTo(mapping.targetFieldId()));

            var historicalSelection = metadata.bindRead(SESSION,
                    selector.withTimeTravelSnapshot(Long.toString(historical)));
            assertThat(historicalSelection.declaration().metadata().columns()).containsExactly("id");
            var historicalView = PaimonSnapshotScanView.open(table, (PaimonTableHandle) historicalSelection.handle(),
                    table.snapshotManager().snapshot(historical));
            var builder = historicalView.newReadBuilder();
            try (var reader = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
                assertThat(reader.hasNext()).isTrue();
                assertThat(reader.next().getLong(0)).isEqualTo(1L);
                assertThat(reader.hasNext()).isFalse();
            }
            metadata.validateReadBinding(SESSION, historicalSelection);
        }
    }

    private static ConnectorTableMetadata.Column column(String name, PangrovaType type, Type declared) {
        return new ConnectorTableMetadata.Column(name, type, OptionalInt.empty(), declared);
    }

    private static void verifyOldOnly(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            assertThat(rows.hasNext()).isTrue();
            var row = rows.next();
            assertThat(row.getLong(0)).isEqualTo(1L);
            for (int field = 1; field < 6; field++) assertThat(row.isNullAt(field)).isTrue();
            assertThat(rows.hasNext()).isFalse();
        }
    }

    private static void verifyBothRows(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        Set<Long> ids = new HashSet<>();
        try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                long id = row.getLong(0);
                ids.add(id);
                if (id == 1) {
                    for (int field = 1; field < 6; field++) assertThat(row.isNullAt(field)).isTrue();
                } else {
                    assertThat(id).isEqualTo(2);
                    assertThat(row.getDecimal(1, 16, 4).toBigDecimal()).isEqualTo(AMOUNT);
                    assertThat(row.getString(2).toString()).isEqualTo("label");
                    assertThat(row.getArray(3).getString(0).toString()).isEqualTo("tag");
                    var map = row.getMap(4);
                    assertThat(map.keyArray().getString(0).toString()).isEqualTo("key");
                    assertThat(map.valueArray().getLong(0)).isEqualTo(99);
                    assertThat(row.getRow(5, 2).getDecimal(0, 16, 4).toBigDecimal()).isEqualTo(AMOUNT);
                    assertThat(row.getRow(5, 2).getString(1).toString()).isEqualTo("caption");
                }
            }
        }
        assertThat(ids).containsExactlyInAnyOrder(1L, 2L);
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
