package org.pangrova.connector.iceberg.write;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrderComparators;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.orc.GenericOrcWriter;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.orc.ORC;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.batch.arrow.ArrowValueWriter;
import org.pangrova.batch.arrow.ColumnarBatch;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.read.IcebergDataFileReader;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortLayout;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Independent SDK source and sink evidence; the actual Native sorter is tested in its own Worker suite. */
class IcebergCompactionArrowRowsTest {
    private static final long HOST_BYTES = 64L * 1024;
    private static final int ROWS = 192;
    private static final LocalDateTime PRE_EPOCH = LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_000);
    @TempDir Path warehouse;

    @ParameterizedTest
    @CsvSource({"PARQUET,false", "ORC,false", "PARQUET,true", "ORC,true"})
    void exactSdkSourceAndRollingSinkPreserveEveryScalarAndTransformedKey(FileFormat format, boolean uuidOrder)
            throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString());
                var allocator = new RootAllocator(HOST_BYTES)) {
            catalog.createNamespace(Namespace.of("native_sort"));
            var table = catalog.createTable(TableIdentifier.of("native_sort", "rows"), schema(format),
                    PartitionSpec.unpartitioned(), Map.of("format-version", format == FileFormat.PARQUET ? "3" : "2",
                            TableProperties.DEFAULT_FILE_FORMAT, format.name()));
            if (uuidOrder) {
                table.replaceSortOrder().asc("uuid_value", NullOrder.NULLS_FIRST).commit();
            } else {
                table.replaceSortOrder().asc(Expressions.truncate("name", 1), NullOrder.NULLS_FIRST)
                        .desc(Expressions.bucket("id", 4), NullOrder.NULLS_LAST)
                        .asc(Expressions.day("nested.event_time"), NullOrder.NULLS_LAST)
                        .desc("score", NullOrder.NULLS_FIRST).asc("amount", NullOrder.NULLS_LAST)
                        .asc("binary_value", NullOrder.NULLS_LAST).commit();
            }
            append(table, format, 0, ROWS / 2);
            append(table, format, ROWS / 2, ROWS);
            long before = table.currentSnapshot().snapshotId();
            var tasks = new ArrayList<FileScanTask>();
            try (var planned = table.newScan().planFiles()) {
                planned.forEach(tasks::add);
            }
            tasks.sort(Comparator.comparing(task -> task.file().location()));
            var original = originalRows(table, tasks);
            assertThat(original).hasSize(ROWS);

            var budget = new NativeSortBudget(HOST_BYTES, 2 * HOST_BYTES, 0, HOST_BYTES, 1);
            try (var transfer = new IcebergCompactionArrowRows(table, tasks, table.sortOrder(), ROWS, budget, () -> {});
                    var sink = new IcebergRollingDataFiles(table, table.schema(), table.spec(),
                            tasks.get(0).file().partition(), 4096, table.sortOrder(),
                            table.location() + "/data/private-sorted-", format)) {
                var layout = transfer.layout();
                List<List<Object>> source = collectWire(transfer, allocator);
                var sdkOrder = SortOrderComparators.forSchema(table.schema(), table.sortOrder());
                var first = new InternalRecordWrapper(table.schema().asStruct());
                var second = new InternalRecordWrapper(table.schema().asStruct());
                Comparator<List<Object>> sdk = (a, b) -> {
                    var left = original.get(Math.toIntExact((Long) a.get(layout.stableOrdinal())));
                    var right = original.get(Math.toIntExact((Long) b.get(layout.stableOrdinal())));
                    int result = sdkOrder.compare(first.wrap(left), second.wrap(right));
                    return result != 0 ? result : Long.compare((Long) a.get(layout.stableOrdinal()),
                            (Long) b.get(layout.stableOrdinal()));
                };
                // All transformed wire keys independently agree with the official comparator.
                for (var left : source) {
                    for (var right : source) {
                        assertThat(Integer.signum(compareWire(layout, left, right)))
                                .isEqualTo(Integer.signum(sdk.compare(left, right)));
                    }
                }

                // Use the official fixture oracle solely to exercise the SDK sink; not a substitute for Native.
                source.sort(sdk);
                writeWire(transfer, allocator, source, sink);
                transfer.requireComplete();
                var outputs = sink.finish();
                IcebergCompactionRows.requireFinalizedRows(outputs, ROWS);
                List<Record> rewritten = new ArrayList<>();
                for (var file : outputs) {
                    assertThat(file.format()).isEqualTo(format);
                    assertThat(file.sortOrderId()).isEqualTo(table.sortOrder().orderId());
                    try (var rows = IcebergDataFileReader.openProjected(table.io().newInputFile(file.location()),
                            file.format(), table.schema(), 0, file.fileSizeInBytes())) {
                        rows.forEach(row -> rewritten.add(row.copy()));
                    }
                }
                assertThat(rewritten).hasSize(ROWS);
                for (int i = 0; i < rewritten.size(); i++) {
                    var expected = original.get(Math.toIntExact((Long) source.get(i).get(layout.stableOrdinal())));
                    for (int col = 0; col < table.schema().columns().size(); col++) {
                        assertThat(rewritten.get(i).get(col)).isEqualTo(expected.get(col));
                    }
                }
                table.refresh();
                assertThat(table.currentSnapshot().snapshotId()).isEqualTo(before);
                assertThat(originalRows(table, tasks)).isEqualTo(original);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            assertThat(allocator.getPeakMemoryAllocation()).isLessThanOrEqualTo(HOST_BYTES);
        }
    }

    @Test
    void equalSdkKeysKeepOriginalPhysicalOrdinalWhileChangedKeysMayStartEarlier() {
        var schema = new Schema(Types.NestedField.required(1, "key", Types.StringType.get()));
        var order = SortOrder.builderFor(schema).asc("key", NullOrder.NULLS_LAST).build();
        var guard = new IcebergCompactionSortKeys(schema, order);
        var row = GenericRecord.create(schema);
        row.setField("key", "山");
        guard.requireNext(row, 2);
        guard.requireNext(row, 9);
        row.setField("key", "海");
        guard.requireNext(row, 1);
        guard.requireNext(row, 7);
        assertThatThrownBy(() -> guard.requireNext(row, 6))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("equal keys");
    }

    private static List<List<Object>> collectWire(IcebergCompactionArrowRows transfer, RootAllocator allocator)
            throws IOException {
        var layout = transfer.layout();
        List<List<Object>> source = new ArrayList<>();
        int batches = 0;
        for (;;) {
            try (var batch = VectorSchemaRoot.create(layout.schema(), allocator)) {
                if (!transfer.next(batch)) break;
                batches++;
                assertThat(batch.getRowCount()).isLessThanOrEqualTo(layout.maxBatchRows());
                try (var view = ColumnarBatch.borrow(batch)) {
                    for (int i = 0; i < view.rowCount(); i++) {
                        var row = new ArrayList<>();
                        for (int col = 0; col < view.columns().size(); col++) row.add(view.value(i, col));
                        assertThat(row.get(layout.stableOrdinal())).isEqualTo((long) source.size());
                        source.add(row);
                    }
                }
                // A borrowed view never closes the host-owned root.
                assertThat(batch.getRowCount()).isPositive();
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
        assertThat(batches).isGreaterThan(1);
        assertThat(source).hasSize(ROWS);
        return source;
    }

    private static void writeWire(IcebergCompactionArrowRows transfer, RootAllocator allocator,
            List<List<Object>> source, IcebergRollingDataFiles sink) {
        for (int offset = 0; offset < source.size(); offset += 8) {
            try (var batch = VectorSchemaRoot.create(transfer.layout().schema(), allocator)) {
                var writers = batch.getFieldVectors().stream().map(ArrowValueWriter::forVector).toList();
                batch.getFieldVectors().forEach(vector -> vector.setInitialCapacity(8));
                batch.allocateNew();
                int rows = Math.min(8, source.size() - offset);
                for (int i = 0; i < rows; i++) {
                    var row = source.get(offset + i);
                    for (int col = 0; col < writers.size(); col++) {
                        writers.get(col).write(i, orderedWire(batch.getSchema().getFields().get(col), row.get(col)));
                    }
                }
                batch.setRowCount(rows);
                transfer.consume(batch, sink::writeSorted);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    private static Object orderedWire(org.apache.arrow.vector.types.pojo.Field field, Object value) {
        if (field.getType() instanceof org.apache.arrow.vector.types.pojo.ArrowType.Map
                && value instanceof Map<?, ?> entries) {
            var key = field.getChildren().get(0).getChildren().get(0);
            var item = field.getChildren().get(0).getChildren().get(1);
            return entries.entrySet().stream().map(entry ->
                    Arrays.asList(orderedWire(key, entry.getKey()), orderedWire(item, entry.getValue()))).toList();
        }
        if (value instanceof Map<?, ?> values) {
            return field.getChildren().stream().map(child -> orderedWire(child, values.get(child.getName()))).toList();
        }
        if (value instanceof List<?> list) {
            return list.stream().map(element -> orderedWire(field.getChildren().get(0), element)).toList();
        }
        return value;
    }

    private static int compareWire(NativeSortLayout layout, List<Object> left, List<Object> right) {
        for (var key : layout.keys()) {
            Object a = left.get(key.ordinal());
            Object b = right.get(key.ordinal());
            int cmp;
            if (a == null || b == null) {
                cmp = a == b ? 0 : (a == null) == key.nullsFirst() ? -1 : 1;
            } else {
                cmp = compareNonNull(a, b);
                if (!key.ascending()) cmp = -cmp;
            }
            if (cmp != 0) return cmp;
        }
        return Long.compare((Long) left.get(layout.stableOrdinal()), (Long) right.get(layout.stableOrdinal()));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static int compareNonNull(Object a, Object b) {
        if (a instanceof byte[] bytes) return Integer.signum(Arrays.compareUnsigned(bytes, (byte[]) b));
        if (a instanceof String string) return Integer.signum(Arrays.compareUnsigned(
                string.getBytes(StandardCharsets.UTF_8), ((String) b).getBytes(StandardCharsets.UTF_8)));
        return Integer.signum(((Comparable) a).compareTo(b));
    }

    private static List<Record> originalRows(Table table, List<FileScanTask> tasks) throws IOException {
        List<Record> result = new ArrayList<>();
        for (var task : tasks) {
            try (var input = IcebergCompactionRows.openWholeFile(table, table.schema(), task, () -> {})) {
                Record row;
                while ((row = input.next()) != null) result.add(row.copy());
            }
        }
        return result;
    }

    private static Schema schema(FileFormat format) {
        var columns = new ArrayList<>(List.of(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "name", Types.StringType.get()),
                Types.NestedField.optional(3, "score", Types.DoubleType.get()),
                Types.NestedField.optional(4, "amount", Types.DecimalType.of(19, 4)),
                Types.NestedField.optional(5, "event_time", Types.TimestampType.withoutZone()),
                Types.NestedField.optional(6, "zoned", Types.TimestampType.withZone()),
                Types.NestedField.optional(7, "binary_value", Types.BinaryType.get()),
                Types.NestedField.optional(8, "fixed_value", Types.FixedType.ofLength(3)),
                Types.NestedField.optional(9, "uuid_value", Types.UUIDType.get()),
                Types.NestedField.optional(10, "date_value", Types.DateType.get()),
                Types.NestedField.optional(11, "float_value", Types.FloatType.get()),
                Types.NestedField.optional(12, "flag", Types.BooleanType.get()),
                Types.NestedField.optional(13, "small", Types.IntegerType.get()),
                Types.NestedField.optional(17, "nested", Types.StructType.of(
                        Types.NestedField.required(18, "event_id", Types.LongType.get()),
                        Types.NestedField.optional(19, "event_time", Types.TimestampType.withoutZone()),
                        Types.NestedField.optional(20, "detail", Types.StructType.of(
                                Types.NestedField.required(21, "description", Types.StringType.get()))))),
                Types.NestedField.optional(22, "samples",
                        Types.ListType.ofOptional(23, Types.TimestampType.withoutZone())),
                Types.NestedField.optional(24, "attributes",
                        Types.MapType.ofOptional(25, 26, Types.StringType.get(), Types.DecimalType.of(19, 4))),
                Types.NestedField.optional(27, "tracks", Types.ListType.ofRequired(28, Types.StructType.of(
                        Types.NestedField.required(29, "event_id", Types.LongType.get()),
                        Types.NestedField.optional(30, "label", Types.StringType.get()))))));

        if (format == FileFormat.PARQUET) {
            columns.add(Types.NestedField.optional(14, "time_value", Types.TimeType.get()));
            columns.add(Types.NestedField.optional(15, "nano", Types.TimestampNanoType.withoutZone()));
            columns.add(Types.NestedField.optional(16, "zoned_nano", Types.TimestampNanoType.withZone()));
        }
        return new Schema(columns);
    }

    private static void append(Table table, FileFormat format, int start, int end) throws IOException {
        var file = table.io().newOutputFile(table.location() + "/data/" + format.addExtension("input" + start));
        DataWriter<Record> writer = switch (format) {
            case PARQUET -> Parquet.writeData(file).forTable(table).withSpec(table.spec())
                    .createWriterFunc(GenericParquetWriter::create).build();
            case ORC -> ORC.writeData(file).forTable(table).withSpec(table.spec())
                    .createWriterFunc(GenericOrcWriter::buildWriter).build();
            default -> throw new IllegalArgumentException("Unsupported fixture format");
        };
        try (writer) {
            for (int i = start; i < end; i++) writer.write(row(table.schema(), i, format));
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static Record row(Schema schema, int i, FileFormat format) {
        String[] names = {"", "a", "山", "海", "\ue000", "😀", "𠀀"};
        Double[] scores = {Double.NEGATIVE_INFINITY, -0.0d, 0.0d, Double.NaN, Double.POSITIVE_INFINITY};
        var row = GenericRecord.create(schema);
        row.setField("id", 9_007_199_254_740_993L + i);
        if (i % 11 != 0) {
            row.setField("name", names[i % names.length] + "训练数据".repeat(i % 8));
            row.setField("score", scores[i % scores.length]);
            row.setField("amount", new BigDecimal("-123456789012345.6789").add(BigDecimal.valueOf(i % 4)));
            row.setField("event_time", PRE_EPOCH.plusDays(i % 3));
            row.setField("zoned", PRE_EPOCH.plusSeconds(i).atOffset(ZoneOffset.ofHours(8)));
            row.setField("binary_value", ByteBuffer.wrap(new byte[] {(byte) (i % 4 * 64), 0, 3}));
            row.setField("fixed_value", new byte[] {(byte) i, (byte) 0x80, 0});
            long[] uuidHalves = {Long.MIN_VALUE, -1L, 0L, Long.MAX_VALUE};
            row.setField("uuid_value", new UUID(uuidHalves[i % 4], uuidHalves[(i / 4) % 4]));
            row.setField("date_value", LocalDate.of(1900, 2, 3).plusDays(i));
            row.setField("float_value", i % 2 == 0 ? -0.0f : Float.NaN);
            row.setField("flag", i % 2 == 0);
            row.setField("small", Integer.MIN_VALUE + i);
            if (i % 3 != 0) {
                var nested = GenericRecord.create(schema.findType("nested").asStructType());
                nested.setField("event_id", 9_007_199_254_740_993L + i);
                if (i % 5 != 0) nested.setField("event_time", PRE_EPOCH.plusDays(i % 3));
                if (i % 4 != 0) {
                    var detail = GenericRecord.create(schema.findType("nested.detail").asStructType());
                    detail.setField("description", "嵌套😀" + i);
                    nested.setField("detail", detail);
                }
                row.setField("nested", nested);
            }
            fillCollections(schema, i, row);
            if (format == FileFormat.PARQUET) {
                row.setField("time_value", LocalTime.of(23, 59, 59, 999_999_000));
                row.setField("nano", PRE_EPOCH.withNano(999_999_999));
                row.setField("zoned_nano", PRE_EPOCH.withNano(999_999_999).atOffset(ZoneOffset.ofHours(8)));
            }
        }
        return row;
    }

    private static void fillCollections(Schema schema, int i, GenericRecord row) {
        if (i % 3 != 0) {
            if (i == 1) {
                var samples = new ArrayList<LocalDateTime>();
                for (int j = 0; j < 128; j++) samples.add(PRE_EPOCH.plusDays(j));
                row.setField("samples", samples);
            } else {
                row.setField("samples", i % 4 == 0 ? List.of()
                        : Arrays.asList(PRE_EPOCH, null, PRE_EPOCH.plusDays(i)));
            }
            var attributes = new LinkedHashMap<String, BigDecimal>();
            if (i % 4 != 0) {
                attributes.put("山😀", new BigDecimal("-123456789012345.6789"));
                attributes.put("空", null);
                if (i == 1) {
                    for (int j = 0; j < 32; j++) attributes.put("量" + j, BigDecimal.valueOf(j).setScale(4));
                }
            }
            row.setField("attributes", attributes);
            var tracks = new ArrayList<Record>();
            if (i % 4 != 0) {
                var type = schema.findType("tracks").asListType().elementType().asStructType();
                for (int j = 0; j < i % 3 + 1; j++) {
                    var track = GenericRecord.create(type);
                    track.setField("event_id", 9_007_199_254_740_993L + i + j);
                    if (j % 2 == 0) track.setField("label", "轨迹😀" + j);
                    tracks.add(track);
                }
            }
            row.setField("tracks", tracks);
        }
    }

}
