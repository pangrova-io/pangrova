package org.pangrova.connector.iceberg;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericDataUtil;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.batch.api.page.Page;
import org.pangrova.batch.arrow.ColumnarBatch;
import org.pangrova.batch.codec.ConnectorBinaryPageCodec;
import org.pangrova.connector.api.data.ColumnarPageSink;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.write.IcebergPageSinkProvider;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.DecimalType;
import org.pangrova.types.value.TypedRow;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies declared Iceberg v3 defaults through DDL, real Parquet sinks and historical reads. */
class IcebergTypedDefaultsIntegrationTest {
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "typed_defaults");
    private static final SchemaTableName NAME = new SchemaTableName("db", "typed_defaults");
    private static final Schema INITIAL = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    private static final BigDecimal AMOUNT = new BigDecimal("12.3400");
    private static final LocalDate DAY = LocalDate.of(1969, 12, 31);
    private static final LocalTime TIME = LocalTime.of(4, 5, 6, 123_456_000);
    private static final LocalDateTime NANO = LocalDateTime.of(2026, 12, 9, 4, 5, 6, 123_456_789);
    private static final OffsetDateTime ZONED = LocalDateTime.of(2026, 12, 9, 4, 5, 6, 123_456_000)
            .atOffset(ZoneOffset.ofHours(8));
    private static final Map<String, Object> DEFAULTS = Map.of("amount", AMOUNT, "event_day", DAY,
            "event_time", TIME, "event_nano", NANO, "event_zoned", ZONED.withOffsetSameInstant(ZoneOffset.UTC));
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metadata"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir Path warehouse;

    @Test
    void declaredDefaultsApplyOnlyToOmittedValuesAcrossWriteFormsAndHistoricalFiles() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var configuration = new Configuration();
        configuration.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        verify(() -> new HadoopCatalog(configuration, warehouse.toString()));
    }

    static <C extends Catalog & SupportsNamespaces & AutoCloseable> void verify(Supplier<C> catalogs)
            throws Exception {
        long original;
        try (var catalog = catalogs.get()) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TABLE, INITIAL, PartitionSpec.unpartitioned(), Map.of("format-version", "3"));
            var metadata = new IcebergMetadata(catalog, "metadata");
            appendInitial(catalog, metadata, table);
            original = table.currentSnapshot().snapshotId();
            metadata.addColumn(SESSION, metadata.getTableHandle(SESSION, NAME),
                    new ConnectorTableMetadata.Column("amount",
                    PangrovaType.DECIMAL, OptionalInt.empty(), new DecimalType(16, 4)), Map.of(), new BigDecimal("12.34"));
            metadata.addColumn(SESSION, metadata.getTableHandle(SESSION, NAME),
                    new ConnectorTableMetadata.Column("event_day", PangrovaType.DATE), Map.of(), DAY);
            metadata.addColumn(SESSION, metadata.getTableHandle(SESSION, NAME),
                    new ConnectorTableMetadata.Column("event_time", PangrovaType.TIME),
                    Map.of(), TIME);
            metadata.addColumn(SESSION, metadata.getTableHandle(SESSION, NAME),
                    new ConnectorTableMetadata.Column("event_nano", PangrovaType.TIMESTAMP_NS), Map.of(), NANO);
            metadata.addColumn(SESSION, metadata.getTableHandle(SESSION, NAME),
                    new ConnectorTableMetadata.Column("event_zoned", PangrovaType.TIMESTAMP_TZ), Map.of(), ZONED);
        }

        try (var catalog = catalogs.get()) {
            var table = catalog.loadTable(TABLE);
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(original);
            assertThat(table.schema().findField("amount").type()).isEqualTo(Types.DecimalType.of(16, 4));
            assertThat(table.schema().findField("event_nano").type()).isEqualTo(Types.TimestampNanoType.withoutZone());
            for (var entry : DEFAULTS.entrySet()) {
                var field = table.schema().findField(entry.getKey());
                assertThat(GenericDataUtil.internalToGeneric(field.type(), field.initialDefault()))
                        .isEqualTo(entry.getValue());
                assertThat(GenericDataUtil.internalToGeneric(field.type(), field.writeDefault()))
                        .isEqualTo(entry.getValue());
            }
            appendAfterEvolution(catalog, new IcebergMetadata(catalog, "metadata"), table);
        }
        try (var catalog = catalogs.get()) {
            var table = catalog.loadTable(TABLE);
            Map<Long, Record> rows = new HashMap<>();
            try (var records = IcebergGenerics.read(table).build()) {
                for (var row : records) {
                    rows.put((Long) row.getField("id"), row.copy());
                }
            }
            assertThat(rows).containsOnlyKeys(1L, 2L, 3L, 4L, 5L, 6L, 7L);
            for (long id : List.of(1L, 2L, 4L, 5L)) {
                DEFAULTS.forEach((column, value) -> assertThat(rows.get(id).getField(column)).isEqualTo(value));
            }
            DEFAULTS.keySet().forEach(column -> assertThat(rows.get(3L).getField(column)).isNull());
            assertThat(rows.get(6L).getField("amount")).isNull();
            assertThat(rows.get(7L).getField("amount")).isEqualTo(new BigDecimal("88.1250"));
            DEFAULTS.forEach((column, value) -> {
                if (!column.equals("amount")) {
                    assertThat(rows.get(6L).getField(column)).isEqualTo(value);
                    assertThat(rows.get(7L).getField(column)).isEqualTo(value);
                }
            });
            try (var old = IcebergGenerics.read(table).useSnapshot(original).project(INITIAL).build()) {
                assertThat(old).singleElement().satisfies(row -> {
                    assertThat(row.size()).isEqualTo(1);
                    assertThat(row.getField("id")).isEqualTo(1L);
                });
            }
        }
    }

    private static void appendInitial(Catalog catalog, IcebergMetadata metadata, Table table) throws Exception {
        var output = metadata.beginInsert(SESSION, metadata.getTableHandle(SESSION, NAME));
        try (var sink = new IcebergPageSinkProvider(catalog).createPageSink(null, SESSION, output)) {
            sink.appendPage(idPage(1L));
            commit(table, sink.finishWithMetadata());
        }
    }

    private static void appendAfterEvolution(Catalog catalog, IcebergMetadata metadata, Table table)
            throws Exception {
        var output = metadata.beginInsert(SESSION, metadata.getTableHandle(SESSION, NAME));
        try (var sink = new IcebergPageSinkProvider(catalog).createPageSink(null, SESSION, output);
                var allocator = new RootAllocator()) {
            sink.appendPage(idPage(2L));
            var nulls = TypedRow.builder().putLong("id", 3L);
            DEFAULTS.keySet().forEach(column -> nulls.putRaw(column, null));
            sink.appendPage(new Page(table.schema().columns().stream().map(Types.NestedField::name).toList(),
                    List.of(nulls.build())));
            try (var batch = idBatch(allocator, 4L)) {
                ((ColumnarPageSink) sink).appendColumnarBatch(batch);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            sink.appendNativePage(ConnectorBinaryPageCodec.fromPage(idPage(5L)));
            try (var batch = decimalBatch(allocator)) {
                ((ColumnarPageSink) sink).appendColumnarBatch(batch);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            commit(table, sink.finishWithMetadata());
        }
    }

    private static Page idPage(long id) {
        return new Page(List.of("id"), List.of(TypedRow.builder().putLong("id", id).build()));
    }

    private static ColumnarBatch idBatch(RootAllocator allocator, long id) throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var vector = new BigIntVector("id", allocator);
                var root = VectorSchemaRoot.of(vector);
                var writer = new ArrowStreamWriter(root, null, bytes)) {
            vector.allocateNew(1);
            vector.setSafe(0, id);
            root.setRowCount(1);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        return ColumnarBatch.open(ByteBuffer.wrap(bytes.toByteArray()), allocator, 1, 1);
    }

    private static ColumnarBatch decimalBatch(RootAllocator allocator) throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var ids = new BigIntVector("id", allocator);
                var amounts = new DecimalVector("amount", allocator, 16, 4);
                var root = VectorSchemaRoot.of(ids, amounts);
                var writer = new ArrowStreamWriter(root, null, bytes)) {
            ids.allocateNew(2);
            amounts.allocateNew(2);
            ids.setSafe(0, 6L);
            ids.setSafe(1, 7L);
            amounts.setNull(0);
            amounts.setSafe(1, new BigDecimal("88.1250"));
            root.setRowCount(2);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        return ColumnarBatch.open(ByteBuffer.wrap(bytes.toByteArray()), allocator, 2, 2);
    }

    private static void commit(Table table, byte[] metadata) throws Exception {
        var files = new ObjectMapper().readTree(metadata);
        assertThat(files.isArray()).isTrue();
        assertThat(files.size()).isPositive();
        var append = table.newAppend();
        for (var file : files) {
            append.appendFile((DataFile) ContentFileParser.fromJson(file, table.spec()));
        }
        append.commit();
        table.refresh();
    }
}
