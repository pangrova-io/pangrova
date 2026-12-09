package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual Iceberg files with ordinary FULL and NONE metrics policies. */
class IcebergCompleteMetricsIntegrationTest {
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "items");
    private static final SchemaTableName NAME = new SchemaTableName("db", "items");
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "label", Types.StringType.get()),
            Types.NestedField.optional(3, "binary", Types.BinaryType.get()));
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metrics"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir Path warehouse;

    @Test
    void incompleteNormalMetricsRemainUnknownAndHistoricalBoundsAreExact() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        verify(() -> new HadoopCatalog(new Configuration(), warehouse.toString()));
    }

    static <C extends Catalog & SupportsNamespaces & AutoCloseable> void verify(Supplier<C> catalogs)
            throws Exception {
        long complete;
        try (var writer = catalogs.get()) {
            writer.createNamespace(Namespace.of("db"));
            var table = writer.buildTable(TABLE, SCHEMA).withProperty("format-version", "2")
                    .withProperty(TableProperties.DEFAULT_WRITE_METRICS_MODE, "full").create();
            var first = append(table, 1L, "alpha", ByteBuffer.wrap(new byte[] {0x7f}));
            var second = append(table, 2L, "zeta", ByteBuffer.wrap(new byte[] {(byte) 0x80}));
            var allNull = append(table, 3L, null, null);
            assertThat(first.lowerBounds()).containsKeys(1, 2, 3);
            assertThat(second.upperBounds()).containsKeys(1, 2, 3);
            assertThat(allNull.nullValueCounts()).containsEntry(2, 1L).containsEntry(3, 1L);
            assertThat(allNull.lowerBounds()).doesNotContainKeys(2, 3);
            complete = table.currentSnapshot().snapshotId();
            table.updateProperties().set(TableProperties.DEFAULT_WRITE_METRICS_MODE, "none")
                    .set(TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + "id", "full").commit();
            var later = append(table, 100L, "later", ByteBuffer.wrap(new byte[] {(byte) 0xff}));
            assertThat(later.nullValueCounts()).containsOnlyKeys(1);
            assertThat(later.lowerBounds()).containsOnlyKeys(1);
        }
        try (var reader = catalogs.get()) {
            Table table = reader.loadTable(TABLE);
            var metadata = new IcebergMetadata(reader, "metrics");
            var current = metadata.getTableHandle(SESSION, NAME);
            assertThat(metadata.getTableStatistics(SESSION, current).rowCount()).isEqualTo(4L);
            var uncertain = metadata.getTableStatistics(SESSION, current).columnStats();
            comparable(uncertain.get("id"), 1L, 100L, 0);
            for (String field : List.of("label", "binary")) {
                var stat = uncertain.get(field);
                assertThat(stat.nullCount()).isEqualTo(-1L);
                assertThat(stat.min()).isNull();
                assertThat(stat.max()).isNull();
            }
            var old = current.withTimeTravelSnapshot(Long.toString(complete));
            var historical = metadata.getTableStatistics(SESSION, old);
            assertThat(historical.rowCount()).isEqualTo(3L);
            comparable(historical.columnStats().get("id"), 1L, 3L, 0);
            comparable(historical.columnStats().get("label"), "alpha", "zeta", 1);
            var binary = historical.columnStats().get("binary");
            assertThat(binary.nullCount()).isEqualTo(1);
            assertThat(binary.min()).isInstanceOf(ByteBuffer.class);
            assertThat(binary.max()).isInstanceOf(ByteBuffer.class);
            var lower = (ByteBuffer) binary.min();
            var upper = (ByteBuffer) binary.max();
            assertThat(lower.isReadOnly()).isTrue();
            assertThat(upper.isReadOnly()).isTrue();
            assertThat(Byte.toUnsignedInt(lower.get(0))).isEqualTo(0x7f);
            assertThat(Byte.toUnsignedInt(upper.get(0))).isEqualTo(0x80);
            assertThat(table.snapshot(complete)).isNotNull();
        }
    }

    private static void comparable(TableStatistics.ColumnStatistics value,
            Comparable<?> min, Comparable<?> max, long nulls) {
        assertThat(value.min()).isEqualTo(min);
        assertThat(value.max()).isEqualTo(max);
        assertThat(value.nullCount()).isEqualTo(nulls);
    }

    private static DataFile append(Table table, long id, String label, ByteBuffer binary) throws IOException {
        var writer = Parquet.writeData(table.io().newOutputFile(
                table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .forTable(table).schema(SCHEMA).withSpec(table.spec())
                .metricsConfig(MetricsConfig.forTable(table))
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            var row = GenericRecord.create(SCHEMA);
            row.setField("id", id);
            row.setField("label", label);
            row.setField("binary", binary);
            writer.write(row);
        }
        var file = writer.toDataFile();
        table.newAppend().appendFile(file).commit();
        return file;
    }
}
