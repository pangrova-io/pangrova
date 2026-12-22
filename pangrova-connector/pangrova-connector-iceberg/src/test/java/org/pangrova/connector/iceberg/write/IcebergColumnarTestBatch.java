package org.pangrova.connector.iceberg.write;

import org.pangrova.batch.arrow.ColumnarBatch;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

/** Single-stream fixtures containing detached scalar and nested values. */
final class IcebergColumnarTestBatch {

    private IcebergColumnarTestBatch() {
    }

    static ColumnarBatch open(BufferAllocator allocator, boolean empty) throws IOException {
        byte[] bytes;
        int rows = empty ? 0 : 2;
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema(), allocator);
                ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            root.allocateNew();
            if (!empty) {
                populate(root);
            }
            root.setRowCount(rows);
            try (ArrowStreamWriter writer = new ArrowStreamWriter(root, null, output)) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
            bytes = output.toByteArray();
        }
        return ColumnarBatch.open(ByteBuffer.wrap(bytes), allocator, rows, 5);
    }

    static ColumnarBatch openExactTemporal(BufferAllocator allocator) throws IOException {
        Schema schema = new Schema(List.of(field("id", new ArrowType.Int(64, true)),
                field("clock_milli", new ArrowType.Time(TimeUnit.MILLISECOND, 32)),
                field("clock_micro", new ArrowType.Time(TimeUnit.MICROSECOND, 64)),
                field("wall_time", new ArrowType.Timestamp(TimeUnit.MICROSECOND, null))));
        byte[] bytes;
        try (var root = VectorSchemaRoot.create(schema, allocator);
                var output = new ByteArrayOutputStream()) {
            root.allocateNew();
            ((BigIntVector) root.getVector("id")).setSafe(0, 1L);
            ((TimeMilliVector) root.getVector("clock_milli")).setSafe(0, 86_399_999);
            ((TimeMicroVector) root.getVector("clock_micro")).setSafe(0, 86_399_123_456L);
            ((TimeStampMicroVector) root.getVector("wall_time")).setSafe(0, -1L);
            root.setRowCount(1);
            try (var writer = new ArrowStreamWriter(root, null, output)) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
            bytes = output.toByteArray();
        }
        return ColumnarBatch.open(ByteBuffer.wrap(bytes), allocator, 1, 4);
    }

    static ColumnarBatch openBinaryIntegers(BufferAllocator allocator, double[] doubles, float[] floats)
            throws IOException {
        Schema schema = new Schema(List.of(field("id", new ArrowType.Int(64, true)),
                field("double_value", new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)),
                field("float_value", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE))));
        byte[] bytes;
        try (var root = VectorSchemaRoot.create(schema, allocator);
                var output = new ByteArrayOutputStream()) {
            root.allocateNew();
            for (int row = 0; row < doubles.length; row++) {
                ((BigIntVector) root.getVector("id")).setSafe(row, row + 1L);
                ((Float8Vector) root.getVector("double_value")).setSafe(row, doubles[row]);
                ((Float4Vector) root.getVector("float_value")).setSafe(row, floats[row]);
            }
            root.setRowCount(doubles.length);
            try (var writer = new ArrowStreamWriter(root, null, output)) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
            bytes = output.toByteArray();
        }
        return ColumnarBatch.open(ByteBuffer.wrap(bytes), allocator, doubles.length, 3);
    }

    private static Schema schema() {
        Field item = new Field("item", FieldType.nullable(ArrowType.Struct.INSTANCE), List.of(
                field("label", ArrowType.Utf8.INSTANCE), field("quantity", new ArrowType.Int(32, true))));
        Field entries = new Field("entries", FieldType.notNullable(ArrowType.Struct.INSTANCE), List.of(
                new Field("key", FieldType.notNullable(new ArrowType.Int(32, true)), List.of()),
                field("value", ArrowType.Utf8.INSTANCE)));
        return new Schema(List.of(
                field("id", new ArrowType.Int(64, true)), field("name", ArrowType.Utf8.INSTANCE),
                new Field("items", FieldType.nullable(ArrowType.List.INSTANCE), List.of(item)),
                new Field("attributes", FieldType.nullable(new ArrowType.Map(false)), List.of(entries)),
                field("payload", ArrowType.Binary.INSTANCE)));
    }

    private static Field field(String name, ArrowType type) {
        return new Field(name, FieldType.nullable(type), List.of());
    }

    private static void populate(VectorSchemaRoot root) {
        BigIntVector ids = (BigIntVector) root.getVector("id");
        ids.setSafe(0, Long.MIN_VALUE);
        ids.setSafe(1, Long.MAX_VALUE);
        VarCharVector names = (VarCharVector) root.getVector("name");
        names.setSafe(0, "café".getBytes(StandardCharsets.UTF_8));
        names.setNull(1);
        VarBinaryVector payload = (VarBinaryVector) root.getVector("payload");
        payload.setSafe(0, new byte[] {0, 1, -1});
        payload.setNull(1);
        populateItems((ListVector) root.getVector("items"));
        populateAttributes((MapVector) root.getVector("attributes"));
    }

    private static void populateItems(ListVector items) {
        StructVector values = (StructVector) items.getDataVector();
        items.startNewValue(0);
        values.setIndexDefined(0);
        values.getChild("label", VarCharVector.class).setSafe(0, "nested".getBytes(StandardCharsets.UTF_8));
        values.getChild("quantity", IntVector.class).setSafe(0, -7);
        values.setNull(1);
        items.endValue(0, 2);
        items.startNewValue(1);
        items.endValue(1, 0);
    }

    private static void populateAttributes(MapVector attributes) {
        StructVector entries = (StructVector) attributes.getDataVector();
        attributes.startNewValue(0);
        entries.setIndexDefined(0);
        entries.setIndexDefined(1);
        IntVector keys = entries.getChild("key", IntVector.class);
        keys.setSafe(0, -7);
        keys.setSafe(1, 9);
        VarCharVector values = entries.getChild("value", VarCharVector.class);
        values.setSafe(0, "typed-key".getBytes(StandardCharsets.UTF_8));
        values.setNull(1);
        attributes.endValue(0, 2);
        attributes.setNull(1);
    }
}
