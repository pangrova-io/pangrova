package org.pangrova.connector.iceberg.write;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.extension.UuidType;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.orc.GenericOrcWriter;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.orc.ORC;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.batch.arrow.ArrowScalarWriter;
import org.pangrova.batch.arrow.ColumnarBatch;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.read.IcebergDataFileReader;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Real official SDK physical source → caller-owned typed Arrow scalar vectors. */
class IcebergArrowScalarSourceTest {
    private static final LocalDateTime MICROS = LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_000);
    private static final LocalDateTime NANOS = MICROS.withNano(999_999_999);
    private static final UUID UUID_VALUE = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
    private static final long ALLOCATOR_BYTES = 2L * 1024 * 1024;
    @TempDir Path warehouse;

    private record Column(Types.NestedField sdk, Field arrow, Object value) {}

    @ParameterizedTest
    @EnumSource(value = FileFormat.class, names = {"PARQUET", "ORC"})
    void callerOwnedScalarVectorsPreserveOriginalSdkTypesAndPhysicalOrdinals(FileFormat format) throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var columns = columns(format);
        var sdkSchema = new Schema(columns.stream().map(Column::sdk).toList());
        var id = TableIdentifier.of("sdk_arrow", "source");
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("sdk_arrow"));
            var table = catalog.createTable(id, sdkSchema, PartitionSpec.unpartitioned(),
                    Map.of("format-version", format == FileFormat.PARQUET ? "3" : "2"));
            writeOriginal(table, format, columns);
        }
        // Reverse the exact field-ID projection, not just the Arrow field names.
        var reversed = new ArrayList<>(columns);
        Collections.reverse(reversed);
        var projection = new Schema(reversed.stream().map(Column::sdk).toList());
        var arrow = new org.apache.arrow.vector.types.pojo.Schema(reversed.stream().map(Column::arrow).toList());
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString());
                var allocator = new RootAllocator(ALLOCATOR_BYTES)) {
            var table = catalog.loadTable(id);
            List<List<Object>> original;
            byte[] ipc;
            try (var root = VectorSchemaRoot.create(arrow, allocator)) {
                root.getFieldVectors().forEach(vector -> vector.setInitialCapacity(3));
                root.allocateNew();
                original = appendSource(table, projection, root);
                assertThat(original).hasSize(3);
                root.setRowCount(original.size());
                try (var bytes = new ByteArrayOutputStream();
                        var writer = new ArrowStreamWriter(root, null, bytes)) {
                    writer.start();
                    writer.writeBatch();
                    writer.end();
                    ipc = bytes.toByteArray();
                }
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            try (var reader = new ArrowStreamReader(new ByteArrayInputStream(ipc), allocator)) {
                assertThat(reader.loadNextBatch()).isTrue();
                assertSchema(reader.getVectorSchemaRoot().getSchema(), arrow);
                assertThat(reader.getVectorSchemaRoot().getRowCount()).isEqualTo(3);
                assertThat(reader.loadNextBatch()).isFalse();
            }
            try (var batch = ColumnarBatch.open(ByteBuffer.wrap(ipc), allocator, 3, reversed.size())) {
                assertThat(batch.columns()).containsExactlyElementsOf(reversed.stream()
                        .map(column -> column.sdk().name()).toList());
                for (int row = 0; row < original.size(); row++) {
                    for (int col = 0; col < reversed.size(); col++) {
                        assertValue(batch.value(row, col), original.get(row).get(col));
                    }
                }
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            assertThat(allocator.getPeakMemoryAllocation()).isLessThanOrEqualTo(ALLOCATOR_BYTES);
        }
    }



    private static List<List<Object>> appendSource(Table table, Schema projection, VectorSchemaRoot root)
            throws IOException {
        var original = new ArrayList<List<Object>>();
        var writers = root.getFieldVectors().stream().map(ArrowScalarWriter::forVector).toList();
        try (var files = table.newScan().planFiles()) {
            for (var file : files) {
                try (var rows = IcebergDataFileReader.openProjected(table.io().newInputFile(file.file().location()),
                        file.file().format(), projection, file.start(), file.length())) {
                    for (var record : rows) {
                        var expected = new ArrayList<Object>();
                        for (int column = 0; column < projection.columns().size(); column++) {
                            Object value = record.get(column);
                            writers.get(column).write(original.size(), value);
                            expected.add(detach(value));
                        }
                        original.add(expected);
                    }
                }
            }
        }
        return original;
    }

    private static void assertSchema(org.apache.arrow.vector.types.pojo.Schema actual,
            org.apache.arrow.vector.types.pojo.Schema expected) {
        assertThat(actual.getFields()).hasSize(expected.getFields().size());
        for (int index = 0; index < expected.getFields().size(); index++) {
            var wanted = expected.getFields().get(index);
            var observed = actual.getFields().get(index);
            assertThat(observed.getName()).isEqualTo(wanted.getName());
            assertThat(observed.isNullable()).isEqualTo(wanted.isNullable());
            if ("arrow.uuid".equals(wanted.getMetadata().get("ARROW:extension:name"))
                    && observed.getType() instanceof UuidType uuid) {
                // Arrow IPC may materialize the official UUID extension from
                // the declared storage metadata when its SDK is registered.
                assertThat(uuid.extensionName()).isEqualTo("arrow.uuid");
                assertThat(uuid.storageType()).isEqualTo(wanted.getType());
            } else {
                assertThat(observed.getType()).isEqualTo(wanted.getType());
                assertThat(observed.getMetadata()).isEqualTo(wanted.getMetadata());
            }
        }
    }

    private static void assertValue(Object actual, Object expected) {
        if (expected instanceof byte[] binary) {
            assertThat((byte[]) actual).containsExactly(binary);
        } else if (expected instanceof Float value) {
            assertThat(Float.floatToRawIntBits((Float) actual)).isEqualTo(Float.floatToRawIntBits(value));
        } else if (expected instanceof Double value) {
            assertThat(Double.doubleToRawLongBits((Double) actual)).isEqualTo(Double.doubleToRawLongBits(value));
        } else {
            assertThat(actual).isEqualTo(expected);
        }
    }

    private static Object detach(Object value) {
        if (value instanceof ByteBuffer binary) {
            byte[] bytes = new byte[binary.remaining()];
            binary.duplicate().get(bytes);
            return bytes;
        }
        if (value instanceof byte[] bytes) return bytes.clone();
        if (value instanceof CharSequence text) return text.toString();
        if (value instanceof OffsetDateTime time) return time.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime();
        return value;
    }

    private static List<Column> columns(FileFormat format) {
        List<Column> fields = new ArrayList<>();
        fields.add(column(1, "id", Types.LongType.get(), new ArrowType.Int(64, true), Long.MAX_VALUE));
        fields.add(column(2, "small", Types.IntegerType.get(), new ArrowType.Int(32, true), Integer.MIN_VALUE));
        fields.add(column(3, "flag", Types.BooleanType.get(), ArrowType.Bool.INSTANCE, true));
        fields.add(column(4, "float_value", Types.FloatType.get(),
                new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE), -0.0f));
        fields.add(column(5, "double_value", Types.DoubleType.get(),
                new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE), -0.0d));
        fields.add(column(6, "name", Types.StringType.get(), ArrowType.Utf8.INSTANCE, "山海😀"));
        fields.add(column(7, "decimal_value", Types.DecimalType.of(19, 4),
                new ArrowType.Decimal(19, 4, 128), new BigDecimal("-123456789012345.6789")));
        fields.add(column(8, "date_value", Types.DateType.get(), new ArrowType.Date(DateUnit.DAY),
                LocalDate.of(1900, 2, 3)));
        fields.add(column(9, "timestamp_value", Types.TimestampType.withoutZone(),
                new ArrowType.Timestamp(TimeUnit.MICROSECOND, null), MICROS));
        fields.add(column(10, "zoned_value", Types.TimestampType.withZone(),
                new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC"), MICROS.atOffset(ZoneOffset.ofHours(8))));
        fields.add(column(11, "binary_value", Types.BinaryType.get(), ArrowType.Binary.INSTANCE,
                ByteBuffer.wrap(new byte[] {(byte) 0xff, 0, 3})));
        fields.add(column(12, "fixed_value", Types.FixedType.ofLength(3), new ArrowType.FixedSizeBinary(3),
                new byte[] {2, (byte) 0x80, 0}));
        fields.add(new Column(Types.NestedField.optional(13, "uuid_value", Types.UUIDType.get()),
                new Field("uuid_value", new FieldType(true, new ArrowType.FixedSizeBinary(16), null,
                        Map.of("ARROW:extension:name", "arrow.uuid", "ARROW:extension:metadata", "")), null), UUID_VALUE));
        if (format == FileFormat.PARQUET) {
            fields.add(column(14, "time_value", Types.TimeType.get(), new ArrowType.Time(TimeUnit.MICROSECOND, 64),
                    LocalTime.of(23, 59, 59, 999_999_000)));
            fields.add(column(15, "nano_value", Types.TimestampNanoType.withoutZone(),
                    new ArrowType.Timestamp(TimeUnit.NANOSECOND, null), NANOS));
            fields.add(column(16, "zoned_nano_value", Types.TimestampNanoType.withZone(),
                    new ArrowType.Timestamp(TimeUnit.NANOSECOND, "UTC"), NANOS.atOffset(ZoneOffset.ofHours(8))));
        }
        return List.copyOf(fields);
    }

    private static Column column(int id, String name, Type type, ArrowType arrow, Object value) {
        var sdk = id == 1 ? Types.NestedField.required(id, name, type) : Types.NestedField.optional(id, name, type);
        return new Column(sdk, new Field(name, new FieldType(sdk.isOptional(), arrow, null), null), value);
    }

    private static void writeOriginal(Table table, FileFormat format, List<Column> columns) throws IOException {
        var output = table.io().newOutputFile(table.location() + "/data/" + format.addExtension("original"));
        DataWriter<Record> writer = switch (format) {
            case PARQUET -> Parquet.writeData(output).forTable(table).withSpec(table.spec())
                    .createWriterFunc(GenericParquetWriter::create).build();
            case ORC -> ORC.writeData(output).forTable(table).withSpec(table.spec())
                    .createWriterFunc(GenericOrcWriter::buildWriter).build();
            default -> throw new IllegalArgumentException("Unsupported fixture format");
        };
        try (writer) {
            for (int index = 0; index < 3; index++) {
                var row = GenericRecord.create(table.schema());
                for (int col = 0; col < columns.size(); col++) {
                    var field = columns.get(col);
                    Object value = index == 1 && field.sdk().isOptional() ? null : field.value();
                    if (col == 0) value = Long.MAX_VALUE - index;
                    if (index == 2 && col == 3) value = Float.NaN;
                    if (index == 2 && col == 4) value = Double.POSITIVE_INFINITY;
                    row.set(col, value);
                }
                writer.write(row);
            }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }
}
