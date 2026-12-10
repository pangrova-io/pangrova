package org.pangrova.connector.iceberg.write;

import org.pangrova.batch.arrow.ColumnarBatch;
import org.pangrova.batch.api.page.Page;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.data.ColumnarPageSink;
import org.apache.arrow.memory.RootAllocator;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises real Parquet sinks using caller-owned stream batches on local storage. */
class IcebergColumnarPageSinkTest {

    @TempDir
    Path warehouse;

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void writesNestedValuesAfterCallerClosesBatch(boolean partitioned, boolean overwrite) throws Exception {
        Table table = createTable(partitioned);
        byte[] metadata;
        try (ColumnarPageSink sink = sink(table, overwrite); RootAllocator allocator = new RootAllocator()) {
            try (ColumnarBatch batch = IcebergColumnarTestBatch.open(allocator, false)) {
                sink.appendColumnarBatch(batch);
                assertThat(batch.value(0, 0)).isEqualTo(Long.MIN_VALUE);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            metadata = sink.finishWithMetadata();
        }
        List<Record> rows = readFiles(table, metadata);
        assertThat(rows).hasSize(2);
        Record first = rows.get(0);
        assertThat(first.getField("id")).isEqualTo(Long.MIN_VALUE);
        assertThat(first.getField("name")).isEqualTo("café");
        assertThat(first.getField("missing")).isNull();
        assertThat(first.getField("payload")).isEqualTo(ByteBuffer.wrap(new byte[] {0, 1, -1}));
        List<?> items = (List<?>) first.getField("items");
        assertThat(items).hasSize(2);
        assertThat(((Record) items.get(0)).getField("label")).isEqualTo("nested");
        assertThat(((Record) items.get(0)).getField("quantity")).isEqualTo(-7L);
        assertThat(items.get(1)).isNull();
        Map<?, ?> attributes = (Map<?, ?>) first.getField("attributes");
        assertThat(attributes).hasSize(2);
        assertThat(attributes.get(-7L)).isEqualTo("typed-key");
        assertThat(attributes.containsKey(9L)).isTrue();
        assertThat(attributes.get(9L)).isNull();
        Record second = rows.get(1);
        assertThat(second.getField("id")).isEqualTo(Long.MAX_VALUE);
        assertThat(second.getField("name")).isNull();
        assertThat((List<?>) second.getField("items")).isEmpty();
        assertThat(second.getField("attributes")).isNull();
        assertThat(second.getField("payload")).isNull();
    }

    @Test
    void writesUtcCanonicalTimestampForDeclaredZonedAndKeepsNaiveWallTime() throws Exception {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "event_time", Types.TimestampType.withZone()),
                Types.NestedField.optional(3, "wall_time", Types.TimestampType.withoutZone()));
        Table table = new HadoopTables(new Configuration())
                .create(schema, PartitionSpec.unpartitioned(), warehouse.resolve("zoned_table").toString());
        var wall = java.time.LocalDateTime.of(2026, 12, 9, 4, 5, 6, 123_456_000);
        var utc = wall.minusHours(8);
        byte[] metadata;
        try (var sink = sink(table, false)) {
            var row = org.pangrova.types.value.TypedRow.builder().putLong("id", 7L)
                    .putRaw("event_time", utc).putRaw("wall_time", wall).build();
            sink.appendPage(new org.pangrova.batch.api.page.Page(List.of("id", "event_time", "wall_time"),
                    List.of(row)));
            metadata = sink.finishWithMetadata();
        }
        assertThat(readFiles(table, metadata)).singleElement().satisfies(row -> {
            assertThat(row.getField("event_time")).isEqualTo(utc.atOffset(java.time.ZoneOffset.UTC));
            assertThat(row.getField("wall_time")).isEqualTo(wall);
        });
    }

    @Test
    void binaryFloatingIntegersReachTheExactPublishedBigintValues() throws Exception {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "double_value", Types.LongType.get()),
                Types.NestedField.optional(3, "float_value", Types.LongType.get()));
        var tables = new HadoopTables(new Configuration());
        String location = warehouse.resolve("binary_integrals").toString();
        Table table = tables.create(schema, PartitionSpec.unpartitioned(), location);
        byte[] metadata;
        try (var staged = sink(table, false); var allocator = new RootAllocator()) {
            try (var batch = IcebergColumnarTestBatch.openBinaryIntegers(allocator,
                    new double[]{0x1.0p62, Math.nextDown(0x1.0p63), -0x1.0p63},
                    new float[]{-0x1.0p62f, Math.nextDown(0x1.0p63f), -0x1.0p63f})) {
                assertThat(batch.value(0, 1)).isEqualTo(0x1.0p62);
                assertThat(batch.value(0, 2)).isEqualTo(-0x1.0p62f);
                staged.appendColumnarBatch(batch);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            metadata = staged.finishWithMetadata();
        }
        assertThat(table.currentSnapshot()).isNull();
        var append = table.newAppend();
        for (JsonNode file : new ObjectMapper().readTree(metadata)) {
            append.appendFile((DataFile) ContentFileParser.fromJson(file, table.specs()));
        }
        append.commit();
        var reopened = new HadoopTables(new Configuration()).load(location);
        long original = reopened.currentSnapshot().snapshotId();
        try (var reader = IcebergGenerics.read(reopened).useSnapshot(original).build()) {
            Map<Long, List<Long>> values = new java.util.HashMap<>();
            for (var row : reader) {
                values.put((Long) row.getField("id"), List.of((Long) row.getField("double_value"),
                        (Long) row.getField("float_value")));
            }
            assertThat(values).containsExactlyInAnyOrderEntriesOf(Map.of(
                    1L, List.of(1L << 62, -(1L << 62)),
                    2L, List.of(Long.MAX_VALUE - 1023L, Long.MAX_VALUE - (1L << 39) + 1L),
                    3L, List.of(Long.MIN_VALUE, Long.MIN_VALUE)));
        }
        try (var staged = sink(reopened, false); var allocator = new RootAllocator()) {
            try (var invalid = IcebergColumnarTestBatch.openBinaryIntegers(allocator,
                    new double[]{0x1.0p63}, new float[]{1.0f})) {
                assertThatThrownBy(() -> staged.appendColumnarBatch(invalid))
                        .isInstanceOf(org.pangrova.connector.api.exception.ConnectorException.class);
                staged.abort();
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            assertThat(staged.finishWithMetadata()).isEmpty();
        }
        assertThat(new HadoopTables(new Configuration()).load(location).currentSnapshot().snapshotId())
                .isEqualTo(original);
    }

    @Test
    void writesExactArrowAndTextTimeAtOfficialSdkMicrosecondPrecision() throws Exception {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "clock_milli", Types.TimeType.get()),
                Types.NestedField.optional(3, "clock_micro", Types.TimeType.get()),
                Types.NestedField.optional(4, "wall_time", Types.TimestampType.withoutZone()));
        var tables = new HadoopTables(new Configuration());
        String location = warehouse.resolve("exact_temporal").toString();
        Table table = tables.create(schema, PartitionSpec.unpartitioned(), location);
        byte[] metadata;
        try (var staged = sink(table, false); var allocator = new RootAllocator()) {
            try (var batch = IcebergColumnarTestBatch.openExactTemporal(allocator)) {
                staged.appendColumnarBatch(batch);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            var row = TypedRow.builder().putRaw("id", 2L).putRaw("clock_milli", "23:59:59.999")
                    .putRaw("clock_micro", "23:59:59.123456")
                    .putRaw("wall_time", LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_000)).build();
            staged.appendPage(new Page(List.of("id", "clock_milli", "clock_micro", "wall_time"), List.of(row)));
            metadata = staged.finishWithMetadata();
        }
        assertThat(table.currentSnapshot()).isNull();
        var append = table.newAppend();
        for (JsonNode file : new ObjectMapper().readTree(metadata)) {
            append.appendFile((DataFile) ContentFileParser.fromJson(file, table.specs()));
        }
        append.commit();
        var reopened = new HadoopTables(new Configuration()).load(location);
        List<Long> ids = new ArrayList<>();
        try (var reader = IcebergGenerics.read(reopened).useSnapshot(reopened.currentSnapshot().snapshotId()).build()) {
            for (var row : reader) {
                ids.add((Long) row.getField("id"));
                assertThat(row.getField("clock_milli")).isEqualTo(LocalTime.of(23, 59, 59, 999_000_000));
                assertThat(row.getField("clock_micro")).isEqualTo(LocalTime.of(23, 59, 59, 123_456_000));
                assertThat(row.getField("wall_time")).isEqualTo(
                        LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_000));
            }
        }
        assertThat(ids).containsExactlyInAnyOrder(1L, 2L);
    }

    @Test
    void recomputesOrdinalsForReorderedAndMissingColumns() throws Exception {
        Table table = createTable(false);
        byte[] metadata;
        try (ColumnarPageSink sink = sink(table, false); RootAllocator allocator = new RootAllocator()) {
            try (ColumnarBatch batch = IcebergColumnarTestBatch.open(allocator, false)) {
                sink.appendColumnarBatch(batch);
                try (ColumnarBatch view = batch.project(List.of("name", "id"),
                        new int[] {1, 0}, new int[] {-1, -1})) {
                    sink.appendColumnarBatch(view);
                }
                assertThat(batch.value(0, 0)).isEqualTo(Long.MIN_VALUE);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            metadata = sink.finishWithMetadata();
        }
        List<Record> rows = readFiles(table, metadata);
        assertThat(rows).hasSize(4);
        assertThat(rows.stream().filter(row -> row.getField("items") == null)).hasSize(2);
        assertThat(rows.stream().filter(row -> "café".equals(row.getField("name"))))
                .allSatisfy(row -> assertThat(row.getField("id")).isEqualTo(Long.MIN_VALUE));
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void emptyBatchWritesNoRows(boolean partitioned, boolean overwrite) throws Exception {
        Table table = createTable(partitioned);
        byte[] metadata;
        try (ColumnarPageSink sink = sink(table, overwrite); RootAllocator allocator = new RootAllocator()) {
            try (ColumnarBatch batch = IcebergColumnarTestBatch.open(allocator, true)) {
                sink.appendColumnarBatch(batch);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            metadata = sink.finishWithMetadata();
        }
        if (overwrite) {
            // An overwrite describes the complete replacement, including an
            // empty one: an unscoped overwrite must clear the table rather
            // than leave the previous content behind.
            JsonNode commit = new ObjectMapper().readTree(metadata);
            assertThat(commit.path("operation").asText()).isEqualTo("OVERWRITE");
            assertThat(commit.path("dataFiles").isArray()).isTrue();
            assertThat(commit.path("dataFiles").size()).isZero();
        } else {
            // Empty append is a no-op.
            assertThat(metadata).isEmpty();
        }
        assertThat(readFiles(table, metadata)).isEmpty();
        try (var files = Files.walk(warehouse)) {
            assertThat(files.filter(path -> path.toString().endsWith(".parquet"))).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cdcAppendEmptyCompletionIsTypedButOrdinaryEmptyAndAbortRemainDistinct(boolean partitioned)
            throws Exception {
        var table = createTable(partitioned);
        var context = new IcebergWriteContext(table, table.schema(), "db", "table");
        try (var sink = IcebergPageSink.forCdcAppend(context)) {
            assertThat(sink.finishWithMetadata()).isEqualTo("[]".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            assertThat(sink.finishWithMetadata()).isEqualTo("[]".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }
        try (var sink = IcebergPageSink.forCdcAppend(context)) {
            sink.abort();
            assertThat(sink.finishWithMetadata()).isEmpty();
        }
        try (var sink = new IcebergPageSink(context)) {
            assertThat(sink.finishWithMetadata()).isEmpty();
        }
        assertThat(table.currentSnapshot()).isNull();
        try (var files = Files.walk(warehouse)) {
            assertThat(files.filter(path -> path.toString().endsWith(".parquet"))).isEmpty();
        }
    }

    @Test
    void writeFailureCanBeAbortedWithoutRetainingBatchOrFiles() throws Exception {
        Table table = createTable(false);
        try (ColumnarPageSink sink = sink(table, false); RootAllocator allocator = new RootAllocator()) {
            try (ColumnarBatch batch = IcebergColumnarTestBatch.open(allocator, false);
                    ColumnarBatch invalid = batch.project(List.of("id"), new int[] {1}, new int[] {-1})) {
                sink.appendColumnarBatch(batch);
                assertThatThrownBy(() -> sink.appendColumnarBatch(invalid)).isInstanceOf(org.pangrova.connector.api.exception.ConnectorException.class);
                assertThat(batch.value(0, 1)).isEqualTo("café");
                sink.abort();
                assertThat(sink.finishWithMetadata()).isEmpty();
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
        assertThat(table.currentSnapshot()).isNull();
        try (var files = Files.walk(warehouse)) {
            assertThat(files.filter(path -> path.toString().endsWith(".parquet"))).isEmpty();
        }
    }

    private Table createTable(boolean partitioned) {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "name", Types.StringType.get()),
                Types.NestedField.optional(3, "items", Types.ListType.ofOptional(4,
                        Types.StructType.of(
                                Types.NestedField.optional(5, "label", Types.StringType.get()),
                                Types.NestedField.optional(6, "quantity", Types.LongType.get())))),
                Types.NestedField.optional(7, "attributes", Types.MapType.ofOptional(
                        8, 9, Types.LongType.get(), Types.StringType.get())),
                Types.NestedField.optional(10, "payload", Types.BinaryType.get()),
                Types.NestedField.optional(11, "missing", Types.StringType.get()));
        PartitionSpec spec = partitioned ? PartitionSpec.builderFor(schema).identity("id").build()
                : PartitionSpec.unpartitioned();
        return new HadoopTables(new Configuration()).create(schema, spec, warehouse.resolve("table").toString());
    }

    private ColumnarPageSink sink(Table table, boolean overwrite) {
        IcebergWriteContext context = new IcebergWriteContext(table, table.schema(), "db", "table");
        return overwrite ? new IcebergOverwritePageSink(context) : new IcebergPageSink(context);
    }

    private List<Record> readFiles(Table table, byte[] metadata) throws Exception {
        List<Record> rows = new ArrayList<>();
        if (metadata.length == 0) {
            return rows;
        }
        JsonNode json = new ObjectMapper().readTree(metadata);
        JsonNode files = json.isArray() ? json : json.get("dataFiles");
        for (JsonNode file : files) {
            DataFile dataFile = (DataFile) ContentFileParser.fromJson(file, table.spec());
            try (CloseableIterable<Record> records = Parquet.read(table.io().newInputFile(dataFile.location()))
                    .project(table.schema())
                    .createReaderFunc(schema -> GenericParquetReaders.buildReader(table.schema(), schema)).build()) {
                records.forEach(record -> rows.add(record.copy()));
            }
        }
        rows.sort(Comparator.comparingLong(row -> (long) row.getField("id")));
        return rows;
    }
}
