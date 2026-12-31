package org.pangrova.testing.integration.e2e.speculation;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.ArtifactObject;

import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OriginalTypedExportRowsTest {
    private static final int DIMENSION = 2;

    @Test
    void comparesOriginalChunkOrderAndFloatBitsAcrossSeveralObjects() throws Exception {
        var rows = new OriginalTypedExportRows(DIMENSION);
        rows.add(member("b", 0, 1), ipc(false, 3));
        rows.add(member("a", 1, 1), ipc(false, 2));
        rows.add(member("a", 0, 1), ipc(false, 1));
        rows.add(member("zero", 0, 0), ipc(false));
        Map<Long, List<Integer>> expected = Map.of(1L, bits(1), 2L, bits(2), 3L, bits(3));
        rows.requireExactRows(expected, List.of(1L, 2L, 3L));
        assertThatThrownBy(() -> rows.requireExactRows(expected, List.of(2L, 1L, 3L)))
                .isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> rows.requireExactRows(Map.of(1L, bits(2), 2L, bits(1), 3L, bits(3)),
                List.of(1L, 2L, 3L))).isInstanceOf(AssertionError.class);
    }

    @Test
    void independentlyRejectsWrongChunkCountPrecisionAndDuplicateRows() throws Exception {
        var rows = new OriginalTypedExportRows(DIMENSION);
        assertThatThrownBy(() -> rows.add(member("a", 0, 2), ipc(false, 1)))
                .isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> rows.add(member("a", 0, 1), ipc(true, 1)))
                .isInstanceOf(AssertionError.class);
        rows.add(member("a", 0, 1), ipc(false, 1));
        rows.add(member("b", 0, 1), ipc(false, 1));
        assertThatThrownBy(() -> rows.requireRowCount(2)).isInstanceOf(AssertionError.class);
    }

    @Test
    void keepsOriginalZeroRowPhysicalSchemaWithoutInventingData() throws Exception {
        var rows = new OriginalTypedExportRows(DIMENSION);
        rows.add(member("a", 0, 0), ipc(false));
        rows.requireExactRows(Map.of(), List.of());
        assertThatThrownBy(() -> rows.add(member("b", 0, 0), ipc(true)))
                .isInstanceOf(AssertionError.class);
    }

    private static List<Integer> bits(long id) {
        return List.of(Float.floatToRawIntBits(id + 0.125f), Float.floatToRawIntBits(-0.0f));
    }

    private static ArtifactObject member(String work, int ordinal, long count) {
        return ArtifactObject.newBuilder().setObjectId(work + "-" + ordinal).setSourceObjectId(work)
                .setOrdinal(ordinal).setRowCount(count).build();
    }

    private static byte[] ipc(boolean doubles, long... ids) throws Exception {
        var coordinate = Field.notNullable("item", new ArrowType.FloatingPoint(
                doubles ? FloatingPointPrecision.DOUBLE : FloatingPointPrecision.SINGLE));
        var schema = new Schema(List.of(Field.notNullable("id", new ArrowType.Int(64, true)),
                new Field("embedding", FieldType.notNullable(ArrowType.List.INSTANCE), List.of(coordinate))));
        var bytes = new ByteArrayOutputStream();
        try (var allocator = new RootAllocator(8 * 1024 * 1024);
                var root = VectorSchemaRoot.create(schema, allocator);
                var writer = new ArrowStreamWriter(root, null, Channels.newChannel(bytes))) {
            root.allocateNew();
            var keys = (BigIntVector) root.getVector("id");
            var vectors = (ListVector) root.getVector("embedding");
            for (int row = 0; row < ids.length; row++) {
                keys.setSafe(row, ids[row]);
                int offset = vectors.startNewValue(row);
                if (doubles) {
                    var coordinates = (Float8Vector) vectors.getDataVector();
                    coordinates.setSafe(offset, ids[row] + 0.125);
                    coordinates.setSafe(offset + 1, -0.0);
                } else {
                    var coordinates = (Float4Vector) vectors.getDataVector();
                    coordinates.setSafe(offset, ids[row] + 0.125f);
                    coordinates.setSafe(offset + 1, -0.0f);
                }
                vectors.endValue(row, DIMENSION);
            }
            root.setRowCount(ids.length);
            writer.start();
            if (ids.length > 0) writer.writeBatch();
            writer.end();
        }
        return bytes.toByteArray();
    }
}
