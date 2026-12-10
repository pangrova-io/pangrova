package org.pangrova.connector.paimon.write;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.batch.arrow.ColumnarBatch;
import org.pangrova.batch.api.page.Page;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.data.ColumnarPageSink;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.connector.paimon.handle.PaimonTableHandleFactory;
import org.apache.arrow.memory.RootAllocator;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalTime;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises native Paimon writers using caller-owned stream batches and local storage. */
class PaimonColumnarPageSinkTest {

    @TempDir
    Path warehouse;

    private Catalog catalog;

    @BeforeEach
    void setUp() throws Exception {
        Options options = new Options();
        options.setString("warehouse", warehouse.resolve("catalog").toString());
        catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
        catalog.createDatabase("db", false);
    }

    @AfterEach
    void tearDown() throws Exception {
        catalog.close();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, -1})
    void writesNestedValuesAfterCallerClosesBatch(int bucket) throws Exception {
        Table table = createTable(bucket);
        var output = output(table, "APPEND");
        try (ColumnarPageSink sink = sink(table, output); RootAllocator allocator = new RootAllocator()) {
            try (ColumnarBatch batch = PaimonColumnarTestBatch.open(allocator, false)) {
                sink.appendColumnarBatch(batch);
                assertThat(batch.value(0, 0)).isEqualTo(Long.MIN_VALUE);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            commit(table, sink.finishWithMetadata(), output, "APPEND");
        }
        List<InternalRow> rows = readRows(table);
        assertThat(rows).hasSize(2);
        assertNestedRow(rows.get(0));
        InternalRow second = rows.get(1);
        assertThat(second.getLong(0)).isEqualTo(Long.MAX_VALUE);
        assertThat(second.isNullAt(1)).isTrue();
        assertThat(second.getArray(2).size()).isZero();
        assertThat(second.isNullAt(3)).isTrue();
        assertThat(second.isNullAt(4)).isTrue();
    }

    @Test
    void binaryFloatingIntegersReachTheExactPublishedBigintValues() throws Exception {
        var schema = Schema.newBuilder().column("id", DataTypes.BIGINT().notNull())
                .column("double_value", DataTypes.BIGINT()).column("float_value", DataTypes.BIGINT())
                .primaryKey("id").option("bucket", "1").option("file.format", "parquet").build();
        var identity = Identifier.create("db", "table");
        catalog.createTable(identity, schema, false);
        var table = catalog.getTable(identity);
        var output = output(table, "APPEND");
        try (var staged = sink(table, output); var allocator = new RootAllocator()) {
            try (var batch = PaimonColumnarTestBatch.openBinaryIntegers(allocator,
                    new double[]{0x1.0p62, Math.nextDown(0x1.0p63), -0x1.0p63},
                    new float[]{-0x1.0p62f, Math.nextDown(0x1.0p63f), -0x1.0p63f})) {
                assertThat(batch.value(0, 1)).isEqualTo(0x1.0p62);
                assertThat(batch.value(0, 2)).isEqualTo(-0x1.0p62f);
                staged.appendColumnarBatch(batch);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            commit(table, staged.finishWithMetadata(), output, "APPEND");
        }
        var options = new Options();
        options.setString("warehouse", warehouse.resolve("catalog").toString());
        try (var independent = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            var published = (FileStoreTable) independent.getTable(identity);
            long original = published.latestSnapshot().orElseThrow().id();
            var rows = readRows(published);
            assertThat(rows).hasSize(3);
            assertThat(rows.get(0).getLong(1)).isEqualTo(1L << 62);
            assertThat(rows.get(0).getLong(2)).isEqualTo(-(1L << 62));
            assertThat(rows.get(1).getLong(1)).isEqualTo(Long.MAX_VALUE - 1023L);
            assertThat(rows.get(1).getLong(2)).isEqualTo(Long.MAX_VALUE - (1L << 39) + 1L);
            assertThat(rows.get(2).getLong(1)).isEqualTo(Long.MIN_VALUE);
            assertThat(rows.get(2).getLong(2)).isEqualTo(Long.MIN_VALUE);
            var next = output(published, "APPEND");
            try (var staged = sink(published, next); var allocator = new RootAllocator()) {
                try (var invalid = PaimonColumnarTestBatch.openBinaryIntegers(allocator,
                        new double[]{0x1.0p63}, new float[]{1.0f})) {
                    assertThatThrownBy(() -> staged.appendColumnarBatch(invalid))
                            .isInstanceOf(ConnectorException.class);
                    staged.abort();
                }
                assertThat(allocator.getAllocatedMemory()).isZero();
                assertThat(staged.finishWithMetadata()).isEmpty();
            }
            assertThat(((FileStoreTable) independent.getTable(identity)).latestSnapshot().orElseThrow().id())
                    .isEqualTo(original);
        }
    }

    @Test
    void writesExactDecimalAndTemporalValuesFromArrowAndTypedRows() throws Exception {
        var schema = Schema.newBuilder().column("id", DataTypes.BIGINT().notNull())
                .column("amount", DataTypes.DECIMAL(24, 2)).column("day", DataTypes.DATE())
                .column("tm", DataTypes.TIME(3)).primaryKey("id")
                .option("bucket", "1").option("file.format", "parquet").build();
        var identity = Identifier.create("db", "table");
        catalog.createTable(identity, schema, false);
        var table = catalog.getTable(identity);
        var output = output(table, "APPEND");
        try (var staged = sink(table, output); var allocator = new RootAllocator()) {
            try (var batch = PaimonColumnarTestBatch.openExactTemporal(allocator)) {
                staged.appendColumnarBatch(batch);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            var row = TypedRow.builder().putRaw("id", 2L).putRaw("amount", new BigDecimal("12.3"))
                    .putRaw("day", LocalDate.of(1969, 12, 31))
                    .putRaw("tm", LocalTime.of(23, 59, 59, 999_000_000)).build();
            staged.appendPage(new Page(List.of("id", "amount", "day", "tm"), List.of(row)));
            var fragment = PaimonSdkWriteFragment.decode(staged.finishWithMetadata(), output);
            assertThat(fragment.eventType().name()).isEqualTo("APPEND");
            try (var commit = table.newBatchWriteBuilder().newCommit()) {
                commit.commit(fragment.messages());
            }
        }
        var options = new Options();
        options.setString("warehouse", warehouse.resolve("catalog").toString());
        try (var independent = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            var rows = readRows(independent.getTable(identity));
            assertThat(rows).hasSize(2);
            assertThat(rows.get(0).getLong(0)).isEqualTo(1L);
            assertThat(rows.get(1).getLong(0)).isEqualTo(2L);
            assertThat(rows).allSatisfy(row -> {
                assertThat(row.getDecimal(1, 24, 2).toBigDecimal()).isEqualTo(new BigDecimal("12.30"));
                assertThat(row.getInt(2)).isEqualTo(-1);
                assertThat(row.getInt(3)).isEqualTo(86_399_999);
            });
        }
    }

    @Test
    void actualSdkV14EnvelopePreservesItsExactSnapshotCheckField() throws Exception {
        var table = createTable(1);
        var initial = output(table, "APPEND");
        try (var writer = sink(table, initial); var allocator = new RootAllocator();
                var batch = PaimonColumnarTestBatch.open(allocator, false)) {
            writer.appendColumnarBatch(batch);
            commit(table, writer.finishWithMetadata(), initial, "APPEND");
        }
        var fresh = (FileStoreTable) catalog.getTable(Identifier.create("db", "table"));
        var allocation = output(fresh, "APPEND");
        long base = allocation.baseSnapshotId();
        assertThat(base).isPositive();
        byte[] raw;
        try (var writer = sink(fresh, allocation); var allocator = new RootAllocator();
                var batch = PaimonColumnarTestBatch.open(allocator, false)) {
            writer.appendColumnarBatch(batch);
            raw = writer.finishWithMetadata();
        }
        var decoded = PaimonSdkWriteFragment.decode(raw, allocation);
        assertThat(decoded.messages()).isNotEmpty();
        var serializer = new CommitMessageSerializer();
        assertThat(serializer.getVersion()).isEqualTo(14);
        // Serialization-only SDK fixture: the official v14 field is set to this
        // fixture's actual base. This augmented message is never published.
        var messages = decoded.messages().stream().map(message ->
                (org.apache.paimon.table.sink.CommitMessage) ((CommitMessageImpl) message)
                        .withCheckFromSnapshot(base)).toList();
        var encoded = PaimonSdkWriteFragment.encode(fresh, allocation, decoded.eventType(), messages);
        var restored = PaimonSdkWriteFragment.decode(encoded, allocation);
        assertThat(restored.messages()).hasSize(messages.size());
        assertThat(restored.objects()).isEqualTo(decoded.objects());
        for (int index = 0; index < messages.size(); index++) {
            assertThat(((CommitMessageImpl) restored.messages().get(index)).checkFromSnapshot()).isEqualTo(base);
            assertThat(serializer.serialize(restored.messages().get(index)))
                    .isEqualTo(serializer.serialize(messages.get(index)));
        }
        assertThat(((FileStoreTable) catalog.getTable(Identifier.create("db", "table")))
                .latestSnapshot().orElseThrow().id()).isEqualTo(base);
    }

    @Test
    void recomputesOrdinalsForReorderedAndMissingColumns() throws Exception {
        Table table = createTable(1);
        var output = output(table, "APPEND");
        try (ColumnarPageSink sink = sink(table, output); RootAllocator allocator = new RootAllocator()) {
            try (ColumnarBatch batch = PaimonColumnarTestBatch.open(allocator, false)) {
                sink.appendColumnarBatch(batch);
                try (ColumnarBatch view = batch.project(List.of("name", "id"),
                        new int[] {1, 0}, new int[] {-1, -1})) {
                    sink.appendColumnarBatch(view);
                }
                assertThat(batch.value(0, 0)).isEqualTo(Long.MIN_VALUE);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            commit(table, sink.finishWithMetadata(), output, "APPEND");
        }
        List<InternalRow> rows = readRows(table);
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0).getLong(0)).isEqualTo(Long.MIN_VALUE);
        assertThat(rows.get(0).getString(1).toString()).isEqualTo("café");
        assertThat(rows.get(1).getLong(0)).isEqualTo(Long.MAX_VALUE);
        assertThat(rows).allSatisfy(row -> {
            assertThat(row.isNullAt(2)).isTrue();
            assertThat(row.isNullAt(3)).isTrue();
            assertThat(row.isNullAt(4)).isTrue();
            assertThat(row.isNullAt(5)).isTrue();
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"APPEND", "OVERWRITE", "DELETE"})
    void emptyBatchWritesNoRows(String operation) throws Exception {
        Table table = createTable(1);
        var output = output(table, operation);
        try (ColumnarPageSink sink = sink(table, output); RootAllocator allocator = new RootAllocator()) {
            try (ColumnarBatch batch = PaimonColumnarTestBatch.open(allocator, true)) {
                sink.appendColumnarBatch(batch);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            commit(table, sink.finishWithMetadata(), output, operation);
        }
        assertThat(readRows(table)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"OVERWRITE", "DELETE"})
    void preservesOverwriteAndDeleteSemantics(String operation) throws Exception {
        Table table = createTable(1);
        try (RootAllocator allocator = new RootAllocator();
                ColumnarBatch batch = PaimonColumnarTestBatch.open(allocator, false)) {
            var appendOutput = output(table, "APPEND");
            try (ColumnarPageSink append = sink(table, appendOutput)) {
                append.appendColumnarBatch(batch);
                commit(table, append.finishWithMetadata(), appendOutput, "APPEND");
            }
            var changeOutput = output(table, operation);
            try (ColumnarPageSink change = sink(table, changeOutput);
                    ColumnarBatch keys = batch.project(List.of("id"), new int[] {0}, new int[] {-1})) {
                change.appendColumnarBatch(keys);
                commit(table, change.finishWithMetadata(), changeOutput, operation);
            }
        }
        List<InternalRow> rows = readRows(table);
        if (operation.equals("DELETE")) {
            assertThat(rows).isEmpty();
        } else {
            assertThat(rows).hasSize(2);
            assertThat(rows).allSatisfy(row -> assertThat(row.isNullAt(1)).isTrue());
        }
    }

    @Test
    void ordinaryAbortAndRepeatedCloseRetireActualUnpublishedOwners() throws Exception {
        Table table = createTable(1);
        var output = output(table, "APPEND");
        try (ColumnarPageSink sink = sink(table, output); RootAllocator allocator = new RootAllocator()) {
            try (ColumnarBatch batch = PaimonColumnarTestBatch.open(allocator, false)) {
                sink.appendColumnarBatch(batch);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
            sink.abort();
            sink.abort();
            assertThat(sink.finishWithMetadata()).isEmpty();
            sink.close();
        }
        assertThat(readRows(table)).isEmpty();
        try (var files = Files.walk(warehouse.resolve("spill"))) {
            assertThat(files.filter(Files::isRegularFile)).isEmpty();
        }
    }

    @Test
    void conversionFailureCanBeAbortedWithoutRetainingBatchOrCommittingRows() throws Exception {
        Table table = createTable(1);
        var output = output(table, "APPEND");
        try (ColumnarPageSink sink = sink(table, output); RootAllocator allocator = new RootAllocator()) {
            try (ColumnarBatch batch = PaimonColumnarTestBatch.open(allocator, false);
                    ColumnarBatch invalid = batch.project(List.of("id"), new int[] {1}, new int[] {-1})) {
                sink.appendColumnarBatch(batch);
                assertThatThrownBy(() -> sink.appendColumnarBatch(invalid))
                        .isInstanceOfSatisfying(ConnectorException.class,
                                error -> assertThat(error.getErrorCode()).isEqualTo(PangrovaErrorCode.CONNECTOR_WRITE_ERROR))
                        .hasCauseInstanceOf(ConnectorException.class)
                        .hasMessageContaining("column id");
                assertThat(batch.value(0, 1)).isEqualTo("café");
                sink.abort();
                assertThat(sink.finishWithMetadata()).isEmpty();
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
        assertThat(readRows(table)).isEmpty();
        try (var files = Files.walk(warehouse.resolve("spill"))) {
            assertThat(files.filter(Files::isRegularFile)).isEmpty();
        }
    }

    private Table createTable(int bucket) throws Exception {
        Schema schema = Schema.newBuilder()
                .column("id", DataTypes.BIGINT().notNull())
                .column("name", DataTypes.STRING())
                .column("items", DataTypes.ARRAY(DataTypes.ROW(
                        DataTypes.FIELD(0, "label", DataTypes.STRING()),
                        DataTypes.FIELD(1, "quantity", DataTypes.BIGINT()))))
                .column("attributes", DataTypes.MAP(DataTypes.BIGINT(), DataTypes.STRING()))
                .column("payload", DataTypes.BYTES())
                .column("missing", DataTypes.STRING())
                .primaryKey("id")
                .option("bucket", Integer.toString(bucket))
                .option("file.format", "parquet")
                .build();
        Identifier identifier = Identifier.create("db", "table");
        catalog.createTable(identifier, schema, false);
        return catalog.getTable(identifier);
    }

    private static PaimonOutputTableHandle output(Table table, String operation) {
        return PaimonTableHandleFactory.outputFromTable("db", "table",
                table, "APPEND".equals(operation) ? "INSERT" : operation);
    }

    private ColumnarPageSink sink(Table table, PaimonOutputTableHandle output) throws Exception {
        String spill = Files.createDirectories(warehouse.resolve("spill")).toString();
        var sdk = (FileStoreTable) table;
        return switch (output.mode()) {
            case "OVERWRITE" -> new PaimonOverwritePageSink(sdk, output, spill);
            case "DELETE" -> new PaimonDeletePageSink(sdk, output, spill);
            default -> new PaimonPageSink(sdk, output, spill);
        };
    }

    private void commit(Table table, byte[] metadata, PaimonOutputTableHandle output, String operation)
            throws Exception {
        requireCurrentSdkVersion(metadata, output);
        var decoded = PaimonSdkWriteFragment.decode(metadata, output);
        assertThat(decoded.eventType().name()).isEqualTo(operation);
        var builder = table.newBatchWriteBuilder();
        if (operation.equals("OVERWRITE")) {
            builder = builder.withOverwrite(Map.of());
        }
        try (var commit = builder.newCommit()) {
            commit.commit(decoded.messages());
        }
    }

    private List<InternalRow> readRows(Table table) throws Exception {
        List<InternalRow> rows = new ArrayList<>();
        var builder = table.newReadBuilder();
        InternalRowSerializer serializer = new InternalRowSerializer(table.rowType());
        try (var iterator = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (iterator.hasNext()) {
                rows.add(serializer.copy(iterator.next()));
            }
        }
        rows.sort(Comparator.comparingLong(row -> row.getLong(0)));
        return rows;
    }

    private static void requireCurrentSdkVersion(byte[] fragment, PaimonOutputTableHandle output) throws Exception {
        var serializer = new org.apache.paimon.table.sink.CommitMessageSerializer();
        assertThat(serializer.getVersion()).isEqualTo(14);
        int versionOffset;
        try (var in = new java.io.DataInputStream(new java.io.ByteArrayInputStream(fragment))) {
            assertThat(in.readInt()).isEqualTo(4);
            in.readLong();
            in.readLong();
            for (int field = 0; field < 4; field++) in.readUTF();
            versionOffset = fragment.length - in.available();
            assertThat(in.readInt()).isEqualTo(serializer.getVersion());
        }
        for (int unsupported : new int[]{11, 13, 15}) {
            var wrongVersion = fragment.clone();
            java.nio.ByteBuffer.wrap(wrongVersion).putInt(versionOffset, unsupported);
            assertThatThrownBy(() -> PaimonSdkWriteFragment.decode(wrongVersion, output))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Unsupported Paimon SDK commit message serializer version");
        }
    }

    private void assertNestedRow(InternalRow row) {
        assertThat(row.getLong(0)).isEqualTo(Long.MIN_VALUE);
        assertThat(row.getString(1).toString()).isEqualTo("café");
        InternalArray items = row.getArray(2);
        assertThat(items.size()).isEqualTo(2);
        assertThat(items.getRow(0, 2).getString(0).toString()).isEqualTo("nested");
        assertThat(items.getRow(0, 2).getLong(1)).isEqualTo(-7L);
        assertThat(items.isNullAt(1)).isTrue();
        InternalMap attributes = row.getMap(3);
        assertThat(attributes.size()).isEqualTo(2);
        Map<Long, String> values = new java.util.LinkedHashMap<>();
        for (int i = 0; i < attributes.size(); i++) {
            values.put(attributes.keyArray().getLong(i), attributes.valueArray().isNullAt(i)
                    ? null : attributes.valueArray().getString(i).toString());
        }
        assertThat(values).containsEntry(-7L, "typed-key").containsEntry(9L, null);
        assertThat(row.getBinary(4)).containsExactly(0, 1, -1);
        assertThat(row.isNullAt(5)).isTrue();
    }
}
