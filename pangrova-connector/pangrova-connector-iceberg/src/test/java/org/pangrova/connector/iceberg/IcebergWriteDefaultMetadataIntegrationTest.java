package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.ColumnValue;

import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** The selected SDK declaration carries current write defaults, independently of historical read defaults. */
class IcebergWriteDefaultMetadataIntegrationTest {
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "defaults");
    private static final SchemaTableName NAME = new SchemaTableName("db", "defaults");
    private static final LocalTime CLOCK = LocalTime.of(23, 59, 59, 123_456_000);
    private static final OffsetDateTime TIMESTAMP = OffsetDateTime.of(2026, 12, 9, 12, 34, 56, 123_456_000,
            ZoneOffset.ofHours(8));
    private static final byte[] BINARY = {0, 1, 2, 3};
    private static final UUID UUID_VALUE = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metadata"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir Path warehouse;

    @Test
    void sdkDefaultMetadataIsSelectedAndIndependentOfInitialDefault() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var configuration = new Configuration();
        configuration.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        verify(() -> new HadoopCatalog(configuration, warehouse.toString()));
    }

    static <C extends Catalog & SupportsNamespaces & AutoCloseable> void verify(Supplier<C> catalogs)
            throws Exception {
        Map<String, ConnectorTableMetadata.Column> original;
        try (var catalog = catalogs.get()) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TABLE,
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                    PartitionSpec.unpartitioned(), Map.of("format-version", "3"));
            var metadata = new IcebergMetadata(catalog, "metadata");
            addDefault(metadata, "priority", PangrovaType.BIGINT, 42L);
            addDefault(metadata, "status", PangrovaType.VARCHAR, "");
            addDefault(metadata, "clock", PangrovaType.TIME, CLOCK);
            addDefault(metadata, "zoned", PangrovaType.TIMESTAMP_TZ, TIMESTAMP);
            // Exercise valid official SDK defaults not added through this SQL DDL surface.
            table.refresh();
            table.updateSchema().addColumn("binary_value", Types.BinaryType.get(), Literal.of(BINARY))
                    .addColumn("uuid_value", Types.UUIDType.get(), Literal.of(UUID_VALUE)).commit();
            original = selectedColumns(metadata);
            assertDefaults(original, 42L);
            table.refresh();
            table.updateSchema().updateColumnDefault("priority", Literal.of(99L)).commit();
        }
        try (var catalog = catalogs.get()) {
            var table = catalog.loadTable(TABLE);
            var field = table.schema().findField("priority");
            assertThat(field.initialDefault()).isEqualTo(42L);
            assertThat(field.writeDefault()).isEqualTo(99L);
            var metadata = new IcebergMetadata(catalog, "metadata");
            var current = selectedColumns(metadata);
            assertDefaults(current, 99L);
            assertThat(original.get("priority").writeDefault()).contains(ColumnValue.of(42L));
            assertThat(current.get("binary_value")).isEqualTo(original.get("binary_value"));
            assertThat(current.get("binary_value").hashCode()).isEqualTo(original.get("binary_value").hashCode());
        }
    }

    private static void addDefault(IcebergMetadata metadata, String name, PangrovaType type, Object value) {
        metadata.addColumn(SESSION, metadata.getTableHandle(SESSION, NAME),
                new ConnectorTableMetadata.Column(name, type), Map.of(), value);
    }

    private static Map<String, ConnectorTableMetadata.Column> selectedColumns(IcebergMetadata metadata) {
        var selected = metadata.bindRead(SESSION, metadata.getTableHandle(SESSION, NAME));
        var declaration = selected.declaration().requireExactDeclaration();
        assertThat(metadata.getTableMetadata(SESSION, selected.handle()).typedColumns())
                .containsExactlyElementsOf(declaration.typedColumns());
        assertThat(declaration.columns()).containsExactly("id", "priority", "status", "clock", "zoned",
                "binary_value", "uuid_value");
        return declaration.typedColumns().stream().collect(Collectors.toMap(ConnectorTableMetadata.Column::name,
                column -> column));
    }

    private static void assertDefaults(Map<String, ConnectorTableMetadata.Column> columns, long priority) {
        assertThat(columns.get("id").writeDefault()).isEmpty();
        assertThat(columns.get("priority").writeDefault()).contains(ColumnValue.of(priority));
        assertThat(columns.get("status").writeDefault()).contains(ColumnValue.of(""));
        assertThat(columns.get("clock").writeDefault()).contains(ColumnValue.of(CLOCK));
        assertThat(columns.get("zoned").writeDefault())
                .contains(ColumnValue.of(LocalDateTime.ofInstant(TIMESTAMP.toInstant(), ZoneOffset.UTC)));
        assertThat(columns.get("binary_value").writeDefault()).contains(ColumnValue.of(BINARY));
        assertThat(columns.get("uuid_value").writeDefault()).contains(ColumnValue.of(UUID_VALUE));
    }
}
