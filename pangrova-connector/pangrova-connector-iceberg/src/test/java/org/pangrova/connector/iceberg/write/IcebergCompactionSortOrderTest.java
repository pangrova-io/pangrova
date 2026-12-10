package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.SortOrderComparators;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.IcebergMaintenanceProcedures;
import org.pangrova.connector.iceberg.read.IcebergDataFileReader;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Verifies actual physical row order for ordinary sorted COMPACT. */
class IcebergCompactionSortOrderTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "key", Types.StringType.get()));
    @TempDir Path warehouse;

    @ParameterizedTest
    @EnumSource(value = FileFormat.class, names = {"PARQUET", "ORC"})
    void compactUsesTheOfficialTransformNullOrderAndSortMetadata(FileFormat format) throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("sort"));
            Path output = warehouse.resolve("sorted-data");
            var table = catalog.createTable(TableIdentifier.of("sort", "compact"),
                    SCHEMA, PartitionSpec.unpartitioned(), Map.of("format-version", "2",
                            TableProperties.WRITE_DATA_LOCATION, output.toString(),
                            TableProperties.DEFAULT_FILE_FORMAT, format.name()));
            table.replaceSortOrder().asc(Expressions.truncate("key", 1), NullOrder.NULLS_FIRST)
                    .desc("id", NullOrder.NULLS_LAST).commit();
            append(table, 1, "aa");
            append(table, 2, "ab");
            append(table, 3, "ba");
            append(table, 4, "bb");
            append(table, 5, null);
            append(table, 6, "ac");
            long before = table.currentSnapshot().snapshotId();

            var summary = new IcebergMaintenanceProcedures(catalog)
                    .execute("compact", Map.of("arg0", "sort.compact")).get(0);
            table.refresh();
            assertThat(summary.getLong("files_compacted")).isEqualTo(6);
            assertThat(summary.getLong("files_produced")).isOne();
            assertThat(table.currentSnapshot().parentId()).isEqualTo(before);
            List<Long> order = new ArrayList<>();
            try (var tasks = table.newScan().planFiles()) {
                for (var task : tasks) {
                    var path = new org.apache.hadoop.fs.Path(task.file().location());
                    assertThat(Path.of(path.toUri().getPath()).getParent()).isEqualTo(output);
                    assertThat(task.file().format()).isEqualTo(format);
                    try (CloseableIterable<Record> rows = IcebergDataFileReader.openProjected(
                            table.io().newInputFile(task.file().location()), task.file().format(), table.schema(),
                            task.start(), task.length())) {
                        rows.forEach(row -> order.add((Long) row.getField("id")));
                    }
                }
            }
            // Null first; 'a' and 'b' are transformed keys, with id descending inside each key.
            assertThat(order).containsExactly(5L, 6L, 2L, 1L, 4L, 3L);
            try (var tasks = table.newScan().planFiles()) {
                assertThat(tasks).singleElement().satisfies(task ->
                        assertThat(task.file().sortOrderId()).isEqualTo(table.sortOrder().orderId()));
            }
        }
    }

    @Test
    void comparatorUsesIcebergInternalTimestampForDayTransform() {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "event_time", Types.TimestampType.withoutZone()));
        var order = SortOrder.builderFor(schema).asc(Expressions.day("event_time"), NullOrder.NULLS_FIRST)
                .desc("id", NullOrder.NULLS_LAST).build();
        List<Record> rows = new ArrayList<>();
        rows.add(timestampRow(schema, 1, LocalDateTime.of(2025, 1, 2, 23, 59)));
        rows.add(timestampRow(schema, 3, LocalDateTime.of(2025, 1, 1, 17, 0)));
        rows.add(timestampRow(schema, 2, LocalDateTime.of(2025, 1, 1, 1, 0)));
        rows.add(timestampRow(schema, 4, null));

        IcebergCompactionExecutor.sortBySortOrder(rows, order, schema);
        assertThat(rows).extracting(row -> row.getField("id")).containsExactly(4L, 3L, 2L, 1L);
    }

    @Test
    void streamingOutputKeysAgreeWithOfficialComparator() {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "nested", Types.StructType.of(
                        Types.NestedField.optional(3, "event_time", Types.TimestampType.withoutZone()))),
                Types.NestedField.optional(4, "amount", Types.DecimalType.of(15, 3)),
                Types.NestedField.optional(5, "key", Types.StringType.get()),
                Types.NestedField.optional(6, "bytes", Types.BinaryType.get()),
                Types.NestedField.optional(7, "score", Types.DoubleType.get()));
        var types = schema.findType("nested").asStructType();
        List<Record> rows = new ArrayList<>();
        String[] labels = {"", "a", "山", "海", "😀"};
        Double[] scores = {Double.NEGATIVE_INFINITY, -0.0, 0.0, Double.NaN, Double.POSITIVE_INFINITY};
        for (int i = 0; i < 12; i++) {
            var row = GenericRecord.create(schema);
            row.setField("id", (long) i);
            if (i != 0) {
                var nested = GenericRecord.create(types);
                if (i != 1) nested.setField("event_time", LocalDateTime.of(1969, 12, 30, i % 3, 0).plusDays(i % 4));
                row.setField("nested", nested);
            }
            if (i != 2) row.setField("amount", new BigDecimal(i % 4 - 2).setScale(3));
            if (i != 3) row.setField("key", labels[i % labels.length]);
            if (i != 4) row.setField("bytes", ByteBuffer.wrap(new byte[] {(byte) (i * 32), 0}));
            if (i != 5) row.setField("score", scores[i % scores.length]);
            rows.add(row);
        }
        var orders = List.of(
                SortOrder.builderFor(schema).asc(Expressions.day("nested.event_time"), NullOrder.NULLS_FIRST)
                        .desc("id", NullOrder.NULLS_LAST).build(),
                SortOrder.builderFor(schema).desc("amount", NullOrder.NULLS_FIRST)
                        .asc(Expressions.truncate("key", 1), NullOrder.NULLS_LAST).build(),
                SortOrder.builderFor(schema).asc("bytes", NullOrder.NULLS_LAST).build(),
                SortOrder.builderFor(schema).desc("score", NullOrder.NULLS_FIRST).build(),
                SortOrder.builderFor(schema).asc("nested.event_time", NullOrder.NULLS_LAST).build());
        for (SortOrder order : orders) {
            var oracle = SortOrderComparators.forSchema(schema, order);
            var first = new InternalRecordWrapper(schema.asStruct());
            var second = new InternalRecordWrapper(schema.asStruct());
            for (var left : rows) {
                for (var right : rows) {
                    var output = new IcebergCompactionSortKeys(schema, order);
                    output.requireNext(left);
                    if (oracle.compare(first.wrap(left), second.wrap(right)) > 0) {
                        assertThatThrownBy(() -> output.requireNext(right)).isInstanceOf(IllegalStateException.class);
                    } else {
                        output.requireNext(right);
                    }
                }
            }
        }
    }

    @Test
    void previousSortKeyIsDetachedFromTheBorrowedBinaryBuffer() {
        var schema = new Schema(Types.NestedField.required(1, "bytes", Types.BinaryType.get()));
        var order = SortOrder.builderFor(schema).asc("bytes", NullOrder.NULLS_LAST).build();
        var output = new IcebergCompactionSortKeys(schema, order);
        var row = GenericRecord.create(schema);
        var bytes = ByteBuffer.wrap(new byte[] {3});
        row.setField("bytes", bytes);
        output.requireNext(row);
        bytes.put(0, (byte) 4);
        output.requireNext(row);
        bytes.put(0, (byte) 2);
        assertThatThrownBy(() -> output.requireNext(row)).isInstanceOf(IllegalStateException.class);
    }

    @ParameterizedTest
    @EnumSource(value = FileFormat.class, names = {"PARQUET", "ORC"})
    void rollingWriterRetainsOrderAcrossFileBoundaries(FileFormat format) throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("sort"));
            var table = catalog.createTable(TableIdentifier.of("sort", "rolling"), SCHEMA,
                    PartitionSpec.unpartitioned());
            table.replaceSortOrder().asc("id", NullOrder.NULLS_LAST).commit();
            List<Long> observed = new ArrayList<>();
            try (var writer = new IcebergRollingDataFiles(table, table.schema(), table.spec(), null, 1,
                    table.sortOrder(), null, format)) {
                for (long id = 1; id <= 6; id++) {
                    var row = GenericRecord.create(table.schema());
                    row.setField("id", id);
                    row.setField("key", "山" + id);
                    writer.write(row);
                }
                // The next ordinary row must still follow the previously emitted
                // row, even when the preceding physical file has rolled.
                var outOfOrder = GenericRecord.create(table.schema());
                outOfOrder.setField("id", 3L);
                assertThatThrownBy(() -> writer.write(outOfOrder)).isInstanceOf(IllegalStateException.class);
                var outputs = writer.finish();
                assertThat(outputs).hasSizeGreaterThan(1);
                for (var file : outputs) {
                    assertThat(file.sortOrderId()).isEqualTo(table.sortOrder().orderId());
                    try (var rows = IcebergDataFileReader.openProjected(table.io().newInputFile(file.location()),
                            file.format(), table.schema(), 0, file.fileSizeInBytes())) {
                        rows.forEach(row -> observed.add((Long) row.getField("id")));
                    }
                }
                assertThat(observed).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
            }
        }
    }

    private static Record timestampRow(Schema schema, long id, LocalDateTime time) {
        var row = GenericRecord.create(schema);
        row.setField("id", id);
        row.setField("event_time", time);
        return row;
    }

    private static void append(Table table, long id, String key) throws IOException {
        var row = GenericRecord.create(table.schema());
        row.setField("id", id);
        row.setField("key", key);
        var writer = Parquet.writeData(table.io().newOutputFile(
                        table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .forTable(table).withSortOrder(org.apache.iceberg.SortOrder.unsorted())
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }
}
