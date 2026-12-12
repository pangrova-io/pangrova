package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.ArrayType;
import org.pangrova.types.Type;
import org.pangrova.types.VectorType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.enums.VectorElementType;
import org.pangrova.types.mapping.PangrovaTypeConverter;
import org.pangrova.types.primitive.VarcharType;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary ARRAY/VECTOR declaration options follow the same Iceberg metadata transaction. */
class IcebergColumnPropertyLifecycleIntegrationTest {
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "column_lifecycle");
    private static final SchemaTableName NAME = new SchemaTableName("db", "column_lifecycle");
    private static final ArrayType LABELS = new ArrayType(VarcharType.UNBOUNDED);
    private static final ArrayType FLOATS = new ArrayType(PangrovaTypeConverter.toType(PangrovaType.FLOAT));
    private static final VectorType VECTOR = new VectorType(3, VectorElementType.FLOAT);
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metadata"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir Path warehouse;

    @Test
    void renameDropReuseKeepOriginalLogicalVectorInHistoricalSnapshots() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var configuration = new Configuration();
        configuration.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        verify(() -> new HadoopCatalog(configuration, warehouse.toString()));
    }

    static <C extends Catalog & SupportsNamespaces & AutoCloseable> void verify(Supplier<C> catalogs)
            throws Exception {
        long original;
        long renamed;
        int originalVectorId;
        try (var catalog = catalogs.get()) {
            catalog.createNamespace(Namespace.of("db"));
            var metadata = new IcebergMetadata(catalog, "metadata");
            var declared = List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
                    column("labels", PangrovaType.ARRAY, LABELS), column("embedding", PangrovaType.VECTOR, VECTOR));
            metadata.createTable(SESSION, new ConnectorTableMetadata(NAME,
                    declared.stream().map(ConnectorTableMetadata.Column::name).toList(), declared,
                    Map.of("format-version", "2", "pangrova.array.element.labels", "VARCHAR")));
            Table table = catalog.loadTable(TABLE);
            originalVectorId = table.schema().findField("embedding").fieldId();
            assertThat(table.properties()).containsEntry("pangrova.vector.dimension.embedding", "3")
                    .containsEntry("pangrova.array.element.labels", "VARCHAR");
            append(table, row(table.schema(), 1L, "labels", "embedding"));
            original = table.currentSnapshot().snapshotId();
            int schemaId = table.schema().schemaId();

            metadata.renameColumn(SESSION, metadata.getTableHandle(SESSION, NAME), "labels", "tags");
            metadata.renameColumn(SESSION, metadata.getTableHandle(SESSION, NAME), "embedding", "features");
            table = catalog.loadTable(TABLE);
            assertThat(table.schema().schemaId()).isEqualTo(schemaId + 2);
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(original);
            assertThat(table.schema().findField("features").fieldId()).isEqualTo(originalVectorId);
            assertThat(table.properties()).containsEntry("pangrova.array.element.tags", "VARCHAR")
                    .containsEntry("pangrova.vector.dimension.features", "3")
                    .doesNotContainKeys("pangrova.array.element.labels", "pangrova.vector.dimension.embedding");
            assertLogical(metadata.getTableMetadata(SESSION, metadata.getTableHandle(SESSION, NAME)),
                    "tags", "features");
            append(table, row(table.schema(), 2L, "tags", "features"));
            renamed = table.currentSnapshot().snapshotId();

            metadata.dropColumn(SESSION, metadata.getTableHandle(SESSION, NAME), "tags");
            metadata.dropColumn(SESSION, metadata.getTableHandle(SESSION, NAME), "features");
            table = catalog.loadTable(TABLE);
            assertThat(table.schema().columns()).extracting(field -> field.name()).containsExactly("id");
            assertThat(table.properties()).doesNotContainKeys("pangrova.array.element.tags",
                    "pangrova.vector.dimension.features");
            metadata.addColumn(SESSION, metadata.getTableHandle(SESSION, NAME),
                    column("features", PangrovaType.ARRAY, FLOATS),
                    Map.of("pangrova.array.element.features", "FLOAT"), null);
        }
        try (var catalog = catalogs.get()) {
            Table table = catalog.loadTable(TABLE);
            assertThat(table.schema().findField("features").fieldId()).isGreaterThan(originalVectorId);
            assertThat(table.properties()).containsEntry("pangrova.array.element.features", "FLOAT")
                    .doesNotContainKey("pangrova.vector.dimension.features");
            var metadata = new IcebergMetadata(catalog, "metadata");
            var handle = metadata.getTableHandle(SESSION, NAME);
            var selection = metadata.bindRead(SESSION, handle);
            assertThat(selection.declaration().metadata().typedColumns())
                    .extracting(ConnectorTableMetadata.Column::type)
                    .containsExactly(PangrovaType.BIGINT, PangrovaType.ARRAY);
            int count = 0;
            try (var rows = IcebergGenerics.read(table).build()) {
                for (Record row : rows) {
                    assertThat(row.getField("features")).isNull();
                    count++;
                }
            }
            assertThat(count).isEqualTo(2);
            metadata.validateReadBinding(SESSION, selection);
            verifyHistory(metadata, table, original, "labels", "embedding", 1);
            verifyHistory(metadata, table, renamed, "tags", "features", 2);
        }
    }

    private static void verifyHistory(IcebergMetadata metadata, Table table,
            long snapshot, String array, String vector, int count) throws Exception {
        var handle = metadata.getTableHandle(SESSION, NAME).withTimeTravelSnapshot(Long.toString(snapshot));
        var selected = metadata.bindRead(SESSION, handle);
        assertLogical(selected.declaration().metadata(), array, vector);
        Schema schema = table.schemas().get(table.snapshot(snapshot).schemaId());
        int observed = 0;
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshot).project(schema).build()) {
            for (Record row : rows) {
                assertThat(row.getField(array)).isEqualTo(List.of("tag"));
                assertThat(row.getField(vector)).isEqualTo(List.of(1.0f, 2.0f, 3.0f));
                observed++;
            }
        }
        assertThat(observed).isEqualTo(count);
        metadata.validateReadBinding(SESSION, selected);
    }

    private static void assertLogical(ConnectorTableMetadata declaration, String array, String vector) {
        assertThat(declaration.columns()).containsExactly("id", array, vector);
        assertThat(declaration.typedColumns()).extracting(ConnectorTableMetadata.Column::type)
                .containsExactly(PangrovaType.BIGINT, PangrovaType.ARRAY, PangrovaType.VECTOR);
        assertThat(declaration.typedColumns().get(2).parameterizedType()).isEqualTo(VECTOR);
    }

    private static ConnectorTableMetadata.Column column(String name, PangrovaType type, Type declared) {
        return new ConnectorTableMetadata.Column(name, type, OptionalInt.empty(), declared);
    }

    private static GenericRecord row(Schema schema, long id, String array, String vector) {
        var row = GenericRecord.create(schema);
        row.setField("id", id);
        row.setField(array, List.of("tag"));
        row.setField(vector, List.of(1.0f, 2.0f, 3.0f));
        return row;
    }

    private static void append(Table table, Record record) throws Exception {
        var writer = Parquet.writeData(table.io().newOutputFile(
                table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .forTable(table).schema(table.schema()).withSpec(table.spec())
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            writer.write(record);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        table.refresh();
    }
}
