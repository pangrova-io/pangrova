package org.pangrova.connector.paimon.write;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.batch.api.page.Page;
import org.pangrova.batch.arrow.ColumnarBatch;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.paimon.handle.PaimonTableHandleFactory;
import org.pangrova.protocol.substrait.generated.GeneratedTypeLayoutNaming;
import org.pangrova.types.value.TypedRow;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonCanonicalRowWriteTest {
    private static final Identifier TABLE = Identifier.create("db", "records");
    private static final String FIRST = GeneratedTypeLayoutNaming.anonymousComputedField(0);
    private static final String SECOND = GeneratedTypeLayoutNaming.anonymousComputedField(1);

    @TempDir
    Path warehouse;

    @Test
    void writesCanonicalArrowFieldsIntoNamedPaimonMembers() throws Exception {
        try (Catalog catalog = openCatalog(); var allocator = new RootAllocator()) {
            FileStoreTable table = createTable(catalog, "label", "quantity");
            var output = PaimonTableHandleFactory.outputFromTable("db", "records", table, "INSERT");
            try (var sink = new PaimonPageSink(table, output, spill());
                    var batch = anonymousBatch(allocator)) {
                sink.appendColumnarBatch(batch);
                sink.appendPage(page(3, Map.of("label", "named")));
                var fragment = PaimonSdkWriteFragment.decode(sink.finishWithMetadata(), output);
                try (var commit = table.newBatchWriteBuilder().newCommit()) {
                    commit.commit(fragment.messages());
                }
            }
        }
        var rows = readRows();
        assertThat(rows).hasSize(3);
        var first = rows.get(0).getRow(1, 2);
        assertThat(first.isNullAt(0)).isFalse();
        assertThat(first.getString(0).toString()).isEqualTo("café");
        assertThat(first.getLong(1)).isEqualTo(-7L);
        var second = rows.get(1).getRow(1, 2);
        assertThat(second.isNullAt(0)).isTrue();
        assertThat(second.getLong(1)).isEqualTo(11L);
        var third = rows.get(2).getRow(1, 2);
        assertThat(third.getString(0).toString()).isEqualTo("named");
        assertThat(third.isNullAt(1)).isTrue();
    }

    @Test
    void keepsExplicitTargetNamesEvenWhenTheyResembleCanonicalPositions() throws Exception {
        try (Catalog catalog = openCatalog()) {
            FileStoreTable table = createTable(catalog, SECOND, FIRST);
            var output = PaimonTableHandleFactory.outputFromTable("db", "records", table, "INSERT");
            try (var sink = new PaimonPageSink(table, output, spill())) {
                sink.appendPage(page(1, Map.of(FIRST, 27L, SECOND, "named by target")));
                var fragment = PaimonSdkWriteFragment.decode(sink.finishWithMetadata(), output);
                try (var commit = table.newBatchWriteBuilder().newCommit()) {
                    commit.commit(fragment.messages());
                }
            }
        }
        var row = readRows().get(0).getRow(1, 2);
        assertThat(row.getString(0).toString()).isEqualTo("named by target");
        assertThat(row.getLong(1)).isEqualTo(27L);
    }

    @Test
    void rejectsIncompleteMixedAndInventedNamesBeforeWriting() throws Exception {
        try (Catalog catalog = openCatalog()) {
            FileStoreTable table = createTable(catalog, "label", "quantity");
            var output = PaimonTableHandleFactory.outputFromTable("db", "records", table, "INSERT");
            List<Map<String, Object>> invalid = List.of(
                    Map.of(SECOND, 5L),
                    Map.of(FIRST, "mixed", "quantity", 5L),
                    Map.of(FIRST, "extra", SECOND, 5L, "invented", 0),
                    Map.of("label", "named", "invented", 5L));
            for (var fields : invalid) {
                try (var sink = new PaimonPageSink(table, output, spill())) {
                    assertThatThrownBy(() -> sink.appendPage(page(1, fields)))
                            .isInstanceOf(ConnectorException.class)
                            .hasRootCauseMessage("Paimon ROW source fields do not match target names"
                                    + " or canonical positions in payload");
                    sink.abort();
                }
            }
        }
        try (Catalog catalog = openCatalog()) {
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).latestSnapshot()).isEmpty();
        }
    }

    private Catalog openCatalog() {
        Options options = new Options();
        options.setString("warehouse", warehouse.resolve("catalog").toString());
        return CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    private static FileStoreTable createTable(Catalog catalog, String first, String second) throws Exception {
        catalog.createDatabase("db", false);
        var schema = Schema.newBuilder().column("id", DataTypes.BIGINT().notNull())
                .column("payload", DataTypes.ROW(DataTypes.FIELD(0, first, DataTypes.STRING()),
                        DataTypes.FIELD(1, second, DataTypes.BIGINT())))
                .primaryKey("id").option("bucket", "1").option("file.format", "parquet").build();
        catalog.createTable(TABLE, schema, false);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private String spill() throws IOException {
        return Files.createDirectories(warehouse.resolve("spill")).toString();
    }

    private List<InternalRow> readRows() throws Exception {
        try (Catalog catalog = openCatalog()) {
            var table = catalog.getTable(TABLE);
            var builder = table.newReadBuilder();
            var serializer = new InternalRowSerializer(table.rowType());
            List<InternalRow> rows = new ArrayList<>();
            try (var iterator = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
                while (iterator.hasNext()) {
                    rows.add(serializer.copy(iterator.next()));
                }
            }
            rows.sort(Comparator.comparingLong(row -> row.getLong(0)));
            return rows;
        }
    }

    private static Page page(long id, Map<String, Object> fields) {
        var row = TypedRow.builder().putLong("id", id).putRaw("payload", fields).build();
        return new Page(List.of("id", "payload"), List.of(row));
    }

    private static ColumnarBatch anonymousBatch(BufferAllocator allocator) throws IOException {
        var bigint = new ArrowType.Int(Long.SIZE, true);
        var payload = new Field("payload", FieldType.nullable(ArrowType.Struct.INSTANCE), List.of(
                Field.nullable(SECOND, bigint), Field.nullable(FIRST, ArrowType.Utf8.INSTANCE)));
        var schema = new org.apache.arrow.vector.types.pojo.Schema(
                List.of(Field.notNullable("id", bigint), payload));
        byte[] bytes;
        try (var root = VectorSchemaRoot.create(schema, allocator); var out = new ByteArrayOutputStream()) {
            root.allocateNew();
            var id = (BigIntVector) root.getVector("id");
            id.setSafe(0, 1L);
            id.setSafe(1, 2L);
            var struct = (StructVector) root.getVector("payload");
            struct.setIndexDefined(0);
            struct.setIndexDefined(1);
            var first = struct.getChild(FIRST, VarCharVector.class);
            first.setSafe(0, "café".getBytes(StandardCharsets.UTF_8));
            first.setNull(1);
            var second = struct.getChild(SECOND, BigIntVector.class);
            second.setSafe(0, -7L);
            second.setSafe(1, 11L);
            root.setRowCount(2);
            try (var writer = new ArrowStreamWriter(root, null, out)) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
            bytes = out.toByteArray();
        }
        return ColumnarBatch.open(ByteBuffer.wrap(bytes), allocator, 2, 2);
    }
}
