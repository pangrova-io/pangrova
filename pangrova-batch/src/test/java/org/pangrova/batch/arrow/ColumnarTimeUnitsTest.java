package org.pangrova.batch.arrow;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeSecVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ColumnarTimeUnitsTest {

    @Test
    void actualArrowTimeUnitsAndNestedMillisecondsRemainZoneFree() throws Exception {
        var millis = new ArrowType.Time(TimeUnit.MILLISECOND, 32);
        var schema = new Schema(List.of(
                field("seconds", new ArrowType.Time(TimeUnit.SECOND, 32)),
                field("millis", millis),
                field("micros", new ArrowType.Time(TimeUnit.MICROSECOND, 64)),
                field("nanos", new ArrowType.Time(TimeUnit.NANOSECOND, 64)),
                new Field("samples", FieldType.nullable(ArrowType.List.INSTANCE), List.of(field("item", millis)))));
        try (var allocator = new RootAllocator()) {
            byte[] bytes;
            try (var root = VectorSchemaRoot.create(schema, allocator);
                    var output = new ByteArrayOutputStream()) {
                root.allocateNew();
                ((TimeSecVector) root.getVector("seconds")).setSafe(0, 86_399);
                ((TimeMilliVector) root.getVector("millis")).setSafe(0, 86_399_999);
                ((TimeMicroVector) root.getVector("micros")).setSafe(0, 86_399_999_999L);
                ((TimeNanoVector) root.getVector("nanos")).setSafe(0, 86_399_999_999_999L);
                var samples = (ListVector) root.getVector("samples");
                samples.startNewValue(0);
                var child = (TimeMilliVector) samples.getDataVector();
                child.setSafe(0, 43_200_123);
                child.setNull(1);
                samples.endValue(0, 2);
                root.getFieldVectors().forEach(vector -> vector.setNull(1));
                root.setRowCount(2);
                try (var writer = new ArrowStreamWriter(root, null, output)) {
                    writer.start();
                    writer.writeBatch();
                    writer.end();
                }
                bytes = output.toByteArray();
            }
            try (var batch = ColumnarBatch.open(ByteBuffer.wrap(bytes), allocator, 2, 5)) {
                assertThat(batch.value(0, 0)).isEqualTo(LocalTime.of(23, 59, 59));
                assertThat(batch.value(0, 1)).isEqualTo(LocalTime.of(23, 59, 59, 999_000_000));
                assertThat(batch.value(0, 2)).isEqualTo(LocalTime.of(23, 59, 59, 999_999_000));
                assertThat(batch.value(0, 3)).isEqualTo(LocalTime.MAX);
                assertThat(batch.value(0, 4)).isEqualTo(Arrays.asList(
                        LocalTime.of(12, 0, 0, 123_000_000), null));
                for (int column = 0; column < batch.columns().size(); column++) {
                    assertThat(batch.value(1, column)).isNull();
                }
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    private static Field field(String name, ArrowType type) {
        return new Field(name, FieldType.nullable(type), List.of());
    }
}
