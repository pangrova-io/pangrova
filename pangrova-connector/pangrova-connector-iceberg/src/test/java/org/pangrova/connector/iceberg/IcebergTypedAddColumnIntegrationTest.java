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
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.schema.IcebergSchemaBuilder;
import org.pangrova.connector.iceberg.type.IcebergTypeMapper;
import org.pangrova.types.ArrayType;
import org.pangrova.types.MapType;
import org.pangrova.types.RowField;
import org.pangrova.types.RowType;
import org.pangrova.types.Type;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.DecimalType;
import org.pangrova.types.primitive.VarcharType;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Real official Iceberg CREATE and ALTER share exact recursively declared data types. */
class IcebergTypedAddColumnIntegrationTest {
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "typed_add");
    private static final SchemaTableName NAME = new SchemaTableName("db", "typed_add");
    private static final SchemaTableName CREATED = new SchemaTableName("db", "typed_create");
    private static final DecimalType DECIMAL = new DecimalType(16, 4);
    private static final ArrayType ARRAY = new ArrayType(DECIMAL);
    private static final MapType MAP = new MapType(VarcharType.UNBOUNDED, ARRAY);
    private static final RowType STRUCT = new RowType(List.of(new RowField("amount", DECIMAL),
            new RowField("samples", ARRAY), new RowField("attributes", MAP)));
    private static final List<ConnectorTableMetadata.Column> DECLARATIONS = List.of(
            column("amount", PangrovaType.DECIMAL, DECIMAL), column("amounts", PangrovaType.ARRAY, ARRAY),
            column("attributes", PangrovaType.MAP, MAP), column("record", PangrovaType.STRUCT, STRUCT));
    private static final BigDecimal FIRST = new BigDecimal("12.3456");
    private static final BigDecimal SECOND = new BigDecimal("-3.4567");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metadata"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir Path warehouse;

    @Test
    void ordinaryTypedAddAndCreatePreserveRecursiveDecimalsAndHistoricalPhysicalRows() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var configuration = new Configuration();
        configuration.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        verify(() -> new HadoopCatalog(configuration, warehouse.toString()));
    }

    static <C extends Catalog & SupportsNamespaces & AutoCloseable> void verify(Supplier<C> catalogs)
            throws Exception {
        long historical;
        int sourceSchema;
        try (var catalog = catalogs.get()) {
            catalog.createNamespace(Namespace.of("db"));
            var metadata = new IcebergMetadata(catalog, "metadata");
            var initialColumn = new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT);
            metadata.createTable(SESSION, new ConnectorTableMetadata(NAME, List.of("id"), List.of(initialColumn),
                    Map.of("format-version", "2")));
            Table table = catalog.loadTable(TABLE);
            sourceSchema = table.schema().schemaId();
            int initialId = table.schema().findField("id").fieldId();
            append(table, GenericRecord.create(table.schema()).copy(Map.of("id", 1L)));
            historical = table.currentSnapshot().snapshotId();

            var all = new ArrayList<ConnectorTableMetadata.Column>();
            all.add(initialColumn);
            all.addAll(DECLARATIONS);
            Map<String, String> properties = Map.of("format-version", "2",
                    "pangrova.array.element.amounts", "DECIMAL(16,4)");
            Schema temporary = IcebergSchemaBuilder.buildIcebergSchema(all, properties);
            assertThat(temporary.idToName()).hasSize(16);
            metadata.createTable(SESSION, new ConnectorTableMetadata(CREATED,
                    all.stream().map(ConnectorTableMetadata.Column::name).toList(), all, properties));
            var fromCreate = catalog.loadTable(TableIdentifier.of("db", "typed_create"));
            verifyTypes(fromCreate.schema());

            for (var column : DECLARATIONS) {
                int before = catalog.loadTable(TABLE).schema().schemaId();
                Map<String, String> structural = column.type() == PangrovaType.ARRAY
                        ? Map.of("pangrova.array.element.amounts", "DECIMAL(16,4)") : Map.of();
                metadata.addColumn(SESSION, metadata.getTableHandle(SESSION, NAME), column, structural, null);
                table = catalog.loadTable(TABLE);
                assertThat(table.schema().schemaId()).isEqualTo(before + 1);
                assertThat(table.currentSnapshot().snapshotId()).isEqualTo(historical);
            }
            verifyTypes(table.schema());
            assertThat(table.schema().findField("id").fieldId()).isEqualTo(initialId);
            assertThat(table.schema().idToName()).hasSize(16);
            assertThat(table.properties()).containsEntry("pangrova.array.element.amounts", "DECIMAL(16,4)");
            var data = GenericRecord.create(table.schema());
            data.setField("id", 2L);
            data.setField("amount", FIRST);
            data.setField("amounts", List.of(FIRST, SECOND));
            data.setField("attributes", Map.of("key", List.of(SECOND)));
            var nested = GenericRecord.create(table.schema().findType("record").asStructType());
            nested.setField("amount", SECOND);
            nested.setField("samples", List.of(FIRST));
            nested.setField("attributes", Map.of("nested", List.of(FIRST, SECOND)));
            data.setField("record", nested);
            append(table, data);
        }
        try (var catalog = catalogs.get()) {
            Table table = catalog.loadTable(TABLE);
            var metadata = new IcebergMetadata(catalog, "metadata");
            var handle = metadata.getTableHandle(SESSION, NAME);
            var bound = metadata.bindRead(SESSION, handle);
            assertThat(bound.declaration().metadata().typedColumns().subList(1, 5))
                    .extracting(ConnectorTableMetadata.Column::parameterizedType)
                    .containsExactlyElementsOf(DECLARATIONS.stream()
                            .map(ConnectorTableMetadata.Column::parameterizedType).toList());
            verifyRows(table);
            metadata.validateReadBinding(SESSION, bound);
            var original = metadata.bindRead(SESSION, handle.withTimeTravelSnapshot(Long.toString(historical)));
            assertThat(original.declaration().metadata().columns()).containsExactly("id");
            try (var rows = IcebergGenerics.read(table).useSnapshot(historical)
                    .project(table.schemas().get(sourceSchema)).build()) {
                var iterator = rows.iterator();
                assertThat(iterator.hasNext()).isTrue();
                assertThat(iterator.next().getField("id")).isEqualTo(1L);
                assertThat(iterator.hasNext()).isFalse();
            }
            metadata.validateReadBinding(SESSION, original);
        }
    }

    private static void verifyTypes(Schema schema) {
        for (var column : DECLARATIONS) {
            assertThat(IcebergTypeMapper.toParameterizedType(schema.findType(column.name())))
                    .isEqualTo(column.parameterizedType());
        }
        assertThat(schema.findType("amount")).isEqualTo(Types.DecimalType.of(16, 4));
        assertThat(schema.findType("amounts").asListType().elementType()).isEqualTo(Types.DecimalType.of(16, 4));
        assertThat(TypeUtil.indexById(schema.asStruct())).hasSize(16);
    }

    private static ConnectorTableMetadata.Column column(String name, PangrovaType type, Type declared) {
        return new ConnectorTableMetadata.Column(name, type, OptionalInt.empty(), declared);
    }

    private static void verifyRows(Table table) throws Exception {
        Set<Long> ids = new HashSet<>();
        try (var rows = IcebergGenerics.read(table).build()) {
            for (Record row : rows) {
                long id = (long) row.getField("id");
                ids.add(id);
                if (id == 1) {
                    for (var column : DECLARATIONS) assertThat(row.getField(column.name())).isNull();
                } else {
                    assertThat(id).isEqualTo(2);
                    assertThat(row.getField("amount")).isEqualTo(FIRST);
                    assertThat(row.getField("amounts")).isEqualTo(List.of(FIRST, SECOND));
                    assertThat(row.getField("attributes")).isEqualTo(Map.of("key", List.of(SECOND)));
                    var nested = (Record) row.getField("record");
                    assertThat(nested.getField("amount")).isEqualTo(SECOND);
                    assertThat(nested.getField("samples")).isEqualTo(List.of(FIRST));
                    assertThat(nested.getField("attributes")).isEqualTo(Map.of("nested", List.of(FIRST, SECOND)));
                }
            }
        }
        assertThat(ids).containsExactlyInAnyOrder(1L, 2L);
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
