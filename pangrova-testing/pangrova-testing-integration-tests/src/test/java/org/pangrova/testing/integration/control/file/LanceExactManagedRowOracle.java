package org.pangrova.testing.integration.control.file;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.Fragment;
import com.lancedb.lance.FragmentMetadata;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.WriteParams;
import com.lancedb.lance.ipc.ScanOptions;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.testing.testkit.file.StageExactRowInventory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Genuine local official SDK row oracle, never accepted table membership or a Native publication receipt. */
final class LanceExactManagedRowOracle {
    private static Schema schema(String column) {
        return new Schema(List.of(new Field(column, FieldType.nullable(ArrowType.Struct.INSTANCE), List.of(
                Field.nullable("uri", new ArrowType.Utf8()),
                Field.nullable("mime_type", new ArrowType.Utf8()),
                Field.nullable("size", new ArrowType.Int(64, true)),
                Field.nullable("checksum", new ArrowType.Utf8()),
                Field.nullable("created_at", new ArrowType.Timestamp(TimeUnit.MICROSECOND, null))))));
    }

    private LanceExactManagedRowOracle() {}

    private record Value(String uri, String mime, long size, String checksum, long createdAtMicros) {
        static Value from(StageImportRows.FileRow row) {
            return new Value(row.uri(), row.mimeType(), row.sizeBytes(), row.checksum(), micros(row.createdAt()));
        }

        @Override public String toString() { return "FILE[size=" + size + ", identity=REDACTED]"; }
    }

    static void verify(Path path, List<StageImportRows.FileRow> rows) throws Exception {
        try (var allocator = new RootAllocator(64L * 1024 * 1024)) {
            long version;
            try (var sdk = create(allocator, path, "payload", rows)) {
                version = sdk.version();
            }
            // Reopen only the actual written SDK version. The fixture publishes no Pangrova catalog or query.
            try (var historical = Dataset.open(allocator, path.toString(),
                    new ReadOptions.Builder().setVersion(Math.toIntExact(version)).build())) {
                assertThat(historical.version()).isEqualTo(version);
                verifySnapshot(historical, "payload", rows);
            }
        }
    }

    static Dataset create(RootAllocator allocator, Path path, String column, List<StageImportRows.FileRow> rows)
            throws Exception {
        try (var root = values(allocator, column, rows); var bytes = new ByteArrayOutputStream();
                var writer = new ArrowStreamWriter(root, null, bytes)) {
            writer.start();
            writer.writeBatch();
            writer.end();
            try (var reader = new ArrowStreamReader(new ByteArrayInputStream(bytes.toByteArray()), allocator);
                    var stream = ArrowArrayStream.allocateNew(allocator)) {
                Data.exportArrayStream(allocator, reader, stream);
                return Dataset.create(allocator, stream, path.toString(), new WriteParams.Builder()
                        .withDataStorageVersion(WriteParams.LanceFileVersion.V2_0)
                        .withEnableStableRowIds(true).withMaxRowsPerFile(2).build());
            }
        }
    }

    static List<FragmentMetadata> prepareAppend(RootAllocator allocator, Path path, String column,
            List<StageImportRows.FileRow> rows) {
        try (var root = values(allocator, column, rows)) {
            return Fragment.create(path.toString(), allocator, root, new WriteParams.Builder()
                    .withMode(WriteParams.WriteMode.APPEND).withEnableStableRowIds(true)
                    .withDataStorageVersion(WriteParams.LanceFileVersion.V2_0)
                    .withMaxRowsPerFile(1).withMaxRowsPerGroup(1).build());
        }
    }

    private static VectorSchemaRoot values(RootAllocator allocator, String column, List<StageImportRows.FileRow> rows) {
        var root = VectorSchemaRoot.create(schema(column), allocator);
        try {
            root.allocateNew();
            var payload = (StructVector) root.getVector(column);
            for (int index = 0; index < rows.size(); index++) {
                var value = Value.from(rows.get(index));
                payload.setIndexDefined(index);
                put(payload, "uri", index, value.uri());
                put(payload, "mime_type", index, value.mime());
                payload.getChild("size", BigIntVector.class).setSafe(index, value.size());
                put(payload, "checksum", index, value.checksum());
                payload.getChild("created_at", TimeStampMicroVector.class).setSafe(index, value.createdAtMicros());
            }
            root.setRowCount(rows.size());
            return root;
        } catch (RuntimeException | Error failure) {
            root.close();
            throw failure;
        }
    }

    static void verifySnapshot(Dataset sdk, String column, List<StageImportRows.FileRow> rows) throws Exception {
        assertThat(read(sdk, column)).containsExactlyInAnyOrderElementsOf(rows.stream().map(Value::from).toList());
    }

    /** Only actual selected format fragments are scanned; no media payload or caller-provided row values are read. */
    static long observe(Fragment fragment, String column, StageExactRowInventory inventory) throws Exception {
        long inspected = 0;
        try (var scan = fragment.newScan(new ScanOptions.Builder().columns(List.of(column)).batchSize(1).build());
                var reader = scan.scanBatches()) {
            while (reader.loadNextBatch()) {
                var root = reader.getVectorSchemaRoot();
                var payload = (StructVector) root.getVector(column);
                assertThat(root.getRowCount()).isLessThanOrEqualTo(1);
                for (int row = 0; row < root.getRowCount(); row++) {
                    var value = value(payload, row);
                    long micros = value.createdAtMicros();
                    var timestamp = Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000),
                            Math.floorMod(micros, 1_000_000) * 1_000L);
                    inventory.observe(value.uri(), value.mime(), value.size(), value.checksum(), timestamp);
                    inspected++;
                }
            }
        }
        return inspected;
    }

    private static List<Value> read(Dataset sdk, String column) throws Exception {
        var result = new ArrayList<Value>();
        try (var scan = sdk.newScan(new ScanOptions.Builder().columns(List.of(column)).batchSize(1).build());
                var reader = scan.scanBatches()) {
            while (reader.loadNextBatch()) {
                var root = reader.getVectorSchemaRoot();
                var payload = (StructVector) root.getVector(column);
                for (int row = 0; row < root.getRowCount(); row++) result.add(value(payload, row));
            }
        }
        return result;
    }

    private static Value value(StructVector payload, int row) {
        assertThat(payload.isNull(row)).isFalse();
        return new Value(text(payload, "uri", row), text(payload, "mime_type", row),
                payload.getChild("size", BigIntVector.class).get(row), text(payload, "checksum", row),
                payload.getChild("created_at", TimeStampMicroVector.class).get(row));
    }

    private static long micros(Instant instant) {
        return Math.addExact(Math.multiplyExact(instant.getEpochSecond(), 1_000_000), instant.getNano() / 1_000);
    }

    private static void put(StructVector value, String name, int row, String text) {
        value.getChild(name, VarCharVector.class).setSafe(row, text.getBytes(StandardCharsets.UTF_8));
    }

    private static String text(StructVector value, String name, int row) {
        return new String(value.getChild(name, VarCharVector.class).get(row), StandardCharsets.UTF_8);
    }
}
