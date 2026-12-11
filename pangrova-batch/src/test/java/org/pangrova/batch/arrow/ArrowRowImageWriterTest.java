package org.pangrova.batch.arrow;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.junit.jupiter.api.Test;
import org.pangrova.types.DeclaredType;
import org.pangrova.types.TypeSignature;
import org.pangrova.types.TypeSignature.TypeParameter;
import org.pangrova.types.primitive.VarcharType;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ArrowRowImageWriterTest {
    private static final long BYTES = 4L * 1024 * 1024;

    @Test
    void oneStandardStreamPreservesActualProjectionAndRecursiveDeclaredValues() throws IOException {
        var nested = row(List.of("value", "nullable"), List.of(decimal(), scalar("BOOLEAN", true)));
        var mapping = collection("MAP", List.of(varchar(false), scalar("BIGINT", true)));
        var repeated = collection("ARRAY", List.of(nested));
        var timestamp = parameterized("TIMESTAMP", 9);
        var declaration = row(List.of("tiny", "small", "id", "nullable", "absent", "nested", "mapping", "timestamp", "bytes"),
                List.of(scalar("TINYINT", false), scalar("SMALLINT", false), scalar("BIGINT", false),
                        varchar(true), varchar(true), repeated, mapping, timestamp, scalar("VARBINARY", true)));
        var tuple = new LinkedHashMap<String, Object>();
        tuple.put("value", new BigDecimal("12345.67"));
        tuple.put("nullable", null);
        var map = new LinkedHashMap<String, Object>();
        map.put("present", 3);
        map.put("null", null);
        var members = new LinkedHashMap<String, Object>();
        var actualTime = LocalDateTime.of(2026, 12, 7, 12, 45, 0, 123456789);
        members.put("timestamp", actualTime);
        members.put("bytes", ByteBuffer.wrap(new byte[]{0, 4, (byte) 0xff}));
        members.put("tiny", -128);
        members.put("small", 32767);
        members.put("id", 17);
        members.put("nullable", null);
        members.put("mapping", map);
        members.put("nested", Arrays.asList(tuple, null));
        try (var allocator = new RootAllocator(BYTES)) {
            var output = new ByteArrayOutputStream();
            ArrowRowImageWriter.write(declaration, members, allocator, output);
            assertThat(allocator.getAllocatedMemory()).isZero();
            var encoded = output.toByteArray();
            output.write(42); // caller still owns its output
            try (var input = new ArrowStreamReader(new ByteArrayInputStream(encoded), allocator)) {
                assertThat(input.loadNextBatch()).isTrue();
                var root = input.getVectorSchemaRoot();
                assertThat(root.getRowCount()).isOne();
                assertThat(root.getSchema().getFields().stream().map(field -> field.getName())).containsExactly(
                        "tiny", "small", "id", "nullable", "nested", "mapping", "timestamp", "bytes");
                assertThat(((TinyIntVector) root.getVector("tiny")).get(0)).isEqualTo((byte) -128);
                assertThat(((SmallIntVector) root.getVector("small")).get(0)).isEqualTo((short) 32767);
                assertThat(((BigIntVector) root.getVector("id")).get(0)).isEqualTo(17L);
                assertThat(root.getVector("nullable").isNull(0)).isTrue();
                assertThat(root.getVector("absent")).isNull();
                var timeVector = root.getVector("timestamp");
                assertThat(timeVector.getField().getType()).isEqualTo(new ArrowType.Timestamp(TimeUnit.NANOSECOND, null));
                assertThat(BatchValues.detach(timeVector.getField(), timeVector.getObject(0))).isEqualTo(actualTime);
                var nestedVector = root.getVector("nested");
                assertThat(BatchValues.detach(nestedVector.getField(), nestedVector.getObject(0)))
                        .isEqualTo(Arrays.asList(tuple, null));
                var mapVector = root.getVector("mapping");
                map.put("present", 3L);
                assertThat(BatchValues.detach(mapVector.getField(), mapVector.getObject(0))).isEqualTo(map);
                assertThat(input.loadNextBatch()).isFalse();
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    @Test
    void declaredTimeUnitsAndOrdinaryMicroTimeRetainExactArrowValues() throws IOException {
        var declaration = row(List.of("milli", "micro", "nano", "ordinary", "nested"),
                List.of(parameterized("TIME", 3), parameterized("TIME", 6), parameterized("TIME", 9),
                        scalar("TIME", false), collection("ARRAY", List.of(parameterized("TIME", 9)))));
        var millis = LocalTime.of(23, 59, 59, 999000000);
        var micros = LocalTime.of(12, 34, 56, 123456000);
        var nanos = LocalTime.of(23, 59, 59, 999999999);
        try (var allocator = new RootAllocator(BYTES)) {
            var output = new ByteArrayOutputStream();
            ArrowRowImageWriter.write(declaration, Map.of("milli", millis, "micro", micros, "nano", nanos,
                    "ordinary", micros, "nested", List.of(nanos, LocalTime.MIDNIGHT)), allocator, output);
            try (var reader = new ArrowStreamReader(new ByteArrayInputStream(output.toByteArray()), allocator)) {
                assertThat(reader.loadNextBatch()).isTrue();
                var root = reader.getVectorSchemaRoot();
                var milli = (TimeMilliVector) root.getVector("milli");
                var micro = (TimeMicroVector) root.getVector("micro");
                var nano = (TimeNanoVector) root.getVector("nano");
                var ordinary = (TimeMicroVector) root.getVector("ordinary");
                assertThat(milli.getField().getType()).isEqualTo(new ArrowType.Time(TimeUnit.MILLISECOND, 32));
                assertThat(micro.getField().getType()).isEqualTo(new ArrowType.Time(TimeUnit.MICROSECOND, 64));
                assertThat(nano.getField().getType()).isEqualTo(new ArrowType.Time(TimeUnit.NANOSECOND, 64));
                assertThat(ordinary.getField().getType()).isEqualTo(micro.getField().getType());
                assertThat(milli.get(0)).isEqualTo((int) (millis.toNanoOfDay() / 1000000L));
                assertThat(micro.get(0)).isEqualTo(micros.toNanoOfDay() / 1000L);
                assertThat(nano.get(0)).isEqualTo(nanos.toNanoOfDay());
                assertThat(ordinary.get(0)).isEqualTo(micro.get(0));
                assertThat(BatchValues.detach(milli.getField(), milli.getObject(0))).isEqualTo(millis);
                var nested = (org.apache.arrow.vector.complex.ListVector) root.getVector("nested");
                var inner = (TimeNanoVector) nested.getDataVector();
                assertThat(inner.get(0)).isEqualTo(nanos.toNanoOfDay());
                assertThat(inner.get(1)).isZero();
                assertThat(reader.loadNextBatch()).isFalse();
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    @Test
    void incompleteNestedMembersAndWidthOverflowAreNotConvertedToNull() {
        var declaration = row(List.of("tiny", "nested"), List.of(scalar("TINYINT", false),
                row(List.of("required", "nullable"), List.of(varchar(false), varchar(true)))));
        try (var allocator = new RootAllocator(BYTES)) {
            assertThatThrownBy(() -> ArrowRowImageWriter.write(declaration, Map.of("tiny", 128), allocator,
                    new ByteArrayOutputStream())).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("overflow");
            assertThatThrownBy(() -> ArrowRowImageWriter.write(declaration,
                    Map.of("nested", Map.of("required", "value")), allocator, new ByteArrayOutputStream()))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("membership");
            assertThatThrownBy(() -> ArrowRowImageWriter.write(declaration, Map.of("unknown", "field"), allocator,
                    new ByteArrayOutputStream())).isInstanceOf(IllegalArgumentException.class);
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    private static DeclaredType scalar(String type, boolean nullable) {
        return new DeclaredType(new TypeSignature(type), nullable, List.of());
    }

    private static DeclaredType varchar(boolean nullable) {
        return new DeclaredType(VarcharType.UNBOUNDED.getTypeSignature(), nullable, List.of());
    }

    private static DeclaredType parameterized(String type, long... parameters) {
        return new DeclaredType(new TypeSignature(type,
                Arrays.stream(parameters).mapToObj(TypeParameter::ofLong).toList()), true, List.of());
    }

    private static DeclaredType decimal() {
        return parameterized("DECIMAL", 18, 2);
    }

    private static DeclaredType row(List<String> names, List<DeclaredType> declarations) {
        var parameters = java.util.stream.IntStream.range(0, names.size())
                .mapToObj(i -> TypeParameter.ofNamedType(names.get(i), declarations.get(i).signature())).toList();
        return new DeclaredType(new TypeSignature("ROW", parameters), true, declarations);
    }

    private static DeclaredType collection(String name, List<DeclaredType> declarations) {
        return new DeclaredType(new TypeSignature(name,
                declarations.stream().map(type -> TypeParameter.ofType(type.signature())).toList()), true, declarations);
    }
}
