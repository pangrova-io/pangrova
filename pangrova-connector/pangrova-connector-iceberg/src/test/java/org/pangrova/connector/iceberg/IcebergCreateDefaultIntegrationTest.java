package org.pangrova.connector.iceberg;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericDataUtil;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.batch.api.page.Page;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.write.IcebergPageSinkProvider;
import org.pangrova.types.Type;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.DecimalType;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.value.TypedRow;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies actual SDK create metadata and physical Parquet sink/read semantics for declared defaults. */
class IcebergCreateDefaultIntegrationTest {
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "created_defaults");
    private static final SchemaTableName NAME = new SchemaTableName("db", "created_defaults");
    private static final BigDecimal AMOUNT = new BigDecimal("12.3400");
    private static final LocalDate DAY = LocalDate.of(1969, 12, 31);
    private static final LocalTime TIME = LocalTime.of(23, 59, 59, 123_456_000);
    private static final UUID UUID_VALUE = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
    private static final byte[] BINARY = {0, 1, 2, 3};
    // Deliberately no timestamp_ns, so a fresh v3 table is selected because of defaults, not the other v3 type.
    private static final List<ConnectorTableMetadata.Column> COLUMNS = List.of(
            new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
            column("priority", PangrovaType.BIGINT, null, 42L),
            column("status", PangrovaType.VARCHAR, null, ""),
            column("amount", PangrovaType.DECIMAL, new DecimalType(16, 4), AMOUNT),
            column("day", PangrovaType.DATE, null, DAY),
            column("clock", PangrovaType.TIME, null, TIME),
            column("payload", PangrovaType.VARBINARY, null, BINARY),
            column("uuid_value", PangrovaType.UUID, null, UUID_VALUE),
            new ConnectorTableMetadata.Column("note", PangrovaType.VARCHAR));
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metadata"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir Path warehouse;

    @Test
    void newTableUsesOfficialV3DefaultsAndPhysicalNullIsNotOmission() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var configuration = new Configuration();
        configuration.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        verify(() -> new HadoopCatalog(configuration, warehouse.toString()));
    }

    static <C extends Catalog & SupportsNamespaces & AutoCloseable> void verify(Supplier<C> catalogs) throws Exception {
        try (var catalog = catalogs.get()) {
            catalog.createNamespace(Namespace.of("db"));
            var metadata = new IcebergMetadata(catalog, "metadata");
            metadata.createTable(SESSION, declaration());
        }
        try (var catalog = catalogs.get()) {
            var table = catalog.loadTable(TABLE);
            assertThat(IcebergFormatVersions.extract(table)).isEqualTo(3);
            for (var column : COLUMNS) {
                var field = table.schema().findField(column.name());
                var expected = column.writeDefault();
                assertThat(defaultValue(field.type(), field.initialDefault())).isEqualTo(expected);
                assertThat(defaultValue(field.type(), field.writeDefault())).isEqualTo(expected);
            }
            var metadata = new IcebergMetadata(catalog, "metadata");
            var output = metadata.beginInsert(SESSION, metadata.getTableHandle(SESSION, NAME));
            try (var sink = new IcebergPageSinkProvider(catalog).createPageSink(null, SESSION, output)) {
                sink.appendPage(new Page(List.of("id"), List.of(TypedRow.builder().putLong("id", 1L).build())));
                var nulls = TypedRow.builder().putLong("id", 2L);
                COLUMNS.subList(1, COLUMNS.size()).forEach(column -> nulls.putRaw(column.name(), null));
                sink.appendPage(new Page(declaration().columns(), List.of(nulls.build())));
                var explicit = TypedRow.builder().putLong("id", 3L).putLong("priority", 7L).putString("status", "value");
                sink.appendPage(new Page(List.of("id", "priority", "status"), List.of(explicit.build())));
                var append = table.newAppend();
                var files = new ObjectMapper().readTree(sink.finishWithMetadata());
                assertThat(files.isArray()).isTrue();
                assertThat(files.size()).isPositive();
                for (var file : files) {
                    append.appendFile((DataFile) ContentFileParser.fromJson(file, table.spec()));
                }
                append.commit();
            }
        }
        try (var catalog = catalogs.get()) {
            var table = catalog.loadTable(TABLE);
            var rows = new HashMap<Long, Record>();
            try (var records = IcebergGenerics.read(table).build()) {
                for (var row : records) rows.put((Long) row.getField("id"), row.copy());
            }
            assertThat(rows.keySet()).containsExactlyInAnyOrder(1L, 2L, 3L);
            for (var column : COLUMNS.subList(1, COLUMNS.size())) {
                var value = column.writeDefault().map(ColumnValue::toRaw).orElse(null);
                if (value instanceof byte[] bytes) value = ByteBuffer.wrap(bytes);
                assertThat(rows.get(1L).getField(column.name())).isEqualTo(value);
                assertThat(rows.get(2L).getField(column.name())).isNull();
            }
            assertThat(rows.get(3L).getField("priority")).isEqualTo(7L);
            assertThat(rows.get(3L).getField("status")).isEqualTo("value");
            assertThat(rows.get(3L).getField("amount")).isEqualTo(AMOUNT);
        }
    }

    private static Optional<ColumnValue> defaultValue(org.apache.iceberg.types.Type type, Object value) {
        var raw = GenericDataUtil.internalToGeneric(type, value);
        if (raw == null) return Optional.empty();
        if (raw instanceof CharSequence text) raw = text.toString();
        return Optional.of(ColumnValue.of(raw));
    }

    private static ConnectorTableMetadata declaration() {
        return new ConnectorTableMetadata(NAME, COLUMNS.stream().map(ConnectorTableMetadata.Column::name).toList(),
                COLUMNS, Map.of());
    }

    private static ConnectorTableMetadata.Column column(String name, PangrovaType type, Type parameterized, Object raw) {
        return new ConnectorTableMetadata.Column(name, type, OptionalInt.empty(),
                parameterized, Optional.of(ColumnValue.of(raw)));
    }
}
