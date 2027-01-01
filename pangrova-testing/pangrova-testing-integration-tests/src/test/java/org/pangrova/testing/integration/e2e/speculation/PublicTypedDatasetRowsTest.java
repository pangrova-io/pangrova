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
import org.pangrova.testing.integration.e2e.ai.SharedAiProvider;

import java.io.ByteArrayOutputStream;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PublicTypedDatasetRowsTest {
    private static final int DIMENSION = SharedAiProvider.EMBEDDING_DIMENSION;
    private static final List<String> COLUMNS = List.of("id", "embedding");
    private static final List<Integer> BITS = Collections.nCopies(DIMENSION, Float.floatToRawIntBits(-0.0f));

    @Test
    void readsOriginalBigintIdsAndFloat32ValuesWithoutCoercion() throws Exception {
        var expected = Map.of(Long.MIN_VALUE, BITS, Long.MAX_VALUE, BITS);
        var result = IndependentTypedMaterializedDatasetE2ETest.read(
                ipc(false, Long.MIN_VALUE, Long.MAX_VALUE), COLUMNS, expected);
        assertThat(result.rows()).containsExactly(Long.MIN_VALUE, Long.MAX_VALUE);
        assertThat(IndependentTypedMaterializedDatasetE2ETest.read(ipc(false), COLUMNS, expected).rows()).isEmpty();
    }

    @Test
    void rejectsFractionalDoubleIdThatWouldTruncateToExpectedBigint() throws Exception {
        assertThatThrownBy(() -> IndependentTypedMaterializedDatasetE2ETest.read(
                ipc(true, 1.5), COLUMNS, Map.of(1L, BITS)))
                .isInstanceOf(AssertionError.class).hasMessageContaining("BIGINT");
    }

    @Test
    void rejectsWrongIdTypeInEmptyStream() throws Exception {
        assertThatThrownBy(() -> IndependentTypedMaterializedDatasetE2ETest.read(
                ipc(true), COLUMNS, Map.of(1L, BITS)))
                .isInstanceOf(AssertionError.class).hasMessageContaining("BIGINT");
    }

    private static byte[] ipc(boolean doubles, Number... ids) throws Exception {
        var type = doubles ? new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE) : new ArrowType.Int(64, true);
        var coordinate = Field.notNullable("item", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE));
        var vector = new FieldType(true, ArrowType.List.INSTANCE, null, Map.of(
                "ARROW:extension:name", "pangrova.vector", "ARROW:extension:metadata", Integer.toString(DIMENSION)));
        var schema = new Schema(List.of(Field.nullable("id", type),
                new Field("embedding", vector, List.of(coordinate))));
        var bytes = new ByteArrayOutputStream();
        try (var allocator = new RootAllocator(8 * 1024 * 1024);
                var root = VectorSchemaRoot.create(schema, allocator);
                var writer = new ArrowStreamWriter(root, null, bytes)) {
            root.allocateNew();
            var embeddings = (ListVector) root.getVector("embedding");
            var values = (Float4Vector) embeddings.getDataVector();
            for (int row = 0; row < ids.length; row++) {
                if (doubles) {
                    ((Float8Vector) root.getVector("id")).setSafe(row, ids[row].doubleValue());
                } else {
                    ((BigIntVector) root.getVector("id")).setSafe(row, ids[row].longValue());
                }
                int offset = embeddings.startNewValue(row);
                for (int i = 0; i < DIMENSION; i++) {
                    values.setSafe(offset + i, -0.0f);
                }
                embeddings.endValue(row, DIMENSION);
            }
            root.setRowCount(ids.length);
            writer.start();
            if (ids.length > 0) writer.writeBatch();
            writer.end();
        }
        return bytes.toByteArray();
    }
}
