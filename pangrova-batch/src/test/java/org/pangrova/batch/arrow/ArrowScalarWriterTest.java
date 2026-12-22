package org.pangrova.batch.arrow;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FixedSizeBinaryVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeStampNanoVector;
import org.apache.arrow.vector.UuidVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ArrowScalarWriterTest {
    private static final long BYTES = 1024L * 1024;
    private static final long NANOS_PER_SECOND = 1_000_000_000L;

    @Test
    void exactSignedNanosecondBoundsAndNullKeepTheirArrowValues() {
        try (var allocator = new RootAllocator(BYTES)) {
            try (var vector = new TimeStampNanoVector("timestamp", allocator)) {
                vector.allocateNew(4);
                var writer = ArrowScalarWriter.forVector(vector);
                long[] values = {Long.MIN_VALUE, -1, 0, Long.MAX_VALUE};
                for (int i = 0; i < values.length; i++) {
                    writer.write(i, LocalDateTime.ofEpochSecond(Math.floorDiv(values[i], NANOS_PER_SECOND),
                            (int) Math.floorMod(values[i], NANOS_PER_SECOND), ZoneOffset.UTC));
                    assertThat(vector.get(i)).isEqualTo(values[i]);
                }
                writer.write(values.length, null);
                assertThat(vector.isNull(values.length)).isTrue();
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    @Test
    void exactScalarWidthAndPrecisionAreNotInferredFromSampleValues() {
        try (var allocator = new RootAllocator(BYTES)) {
            try (var decimal = new DecimalVector("decimal", allocator, 8, 3);
                    var fixed = new FixedSizeBinaryVector("fixed", allocator, 3);
                    var uuid = new UuidVector("uuid", allocator);
                    var time = new TimeMicroVector("time", allocator)) {
                decimal.allocateNew(2);
                fixed.allocateNew(2);
                uuid.allocateNew(2);
                time.allocateNew(2);
                var decimalWriter = ArrowScalarWriter.forVector(decimal);
                var fixedWriter = ArrowScalarWriter.forVector(fixed);
                var uuidWriter = ArrowScalarWriter.forVector(uuid);
                var timeWriter = ArrowScalarWriter.forVector(time);
                var number = new BigDecimal("-12345.678");
                decimalWriter.write(0, number);
                assertThat(decimal.getObject(0)).isEqualTo(number);
                byte[] bytes = {4, 0, (byte) 0xff, 6};
                var slice = ByteBuffer.wrap(bytes, 1, 3);
                fixedWriter.write(0, slice);
                assertThat(fixed.getObject(0)).containsExactly((byte) 0, (byte) 0xff, (byte) 6);
                assertThat(slice.position()).isOne();
                var identity = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
                uuidWriter.write(0, identity);
                assertThat(uuid.getObject(0)).isEqualTo(identity);
                var dayTime = LocalTime.of(23, 59, 59, 999_999_000);
                timeWriter.write(0, dayTime);
                assertThat(time.get(0)).isEqualTo(dayTime.toNanoOfDay() / 1_000L);
                assertThatThrownBy(() -> decimalWriter.write(1, new BigDecimal("1.2345")))
                        .isInstanceOf(ArithmeticException.class);
                assertThatThrownBy(() -> timeWriter.write(1, dayTime.plusNanos(1)))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    @Test
    void requiredColumnRemainsRequiredAndNeverGetsFallbackNull() {
        try (var allocator = new RootAllocator(BYTES);
                var root = VectorSchemaRoot.create(new Schema(List.of(new Field("id",
                        FieldType.notNullable(new ArrowType.Int(64, true)), null))), allocator)) {
            root.allocateNew();
            var writer = ArrowScalarWriter.forVector(root.getVector(0));
            writer.write(0, Long.MAX_VALUE);
            assertThat(root.getVector(0).getObject(0)).isEqualTo(Long.MAX_VALUE);
            assertThat(root.getSchema().getFields().get(0).isNullable()).isFalse();
            assertThatThrownBy(() -> writer.write(1, null)).isInstanceOf(IllegalArgumentException.class);
        }
    }
}
