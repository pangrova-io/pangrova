package org.pangrova.batch.arrow;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.extension.JsonType;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.junit.jupiter.api.Test;
import org.pangrova.types.DeclaredType;
import org.pangrova.types.TypeSignature;
import org.pangrova.types.TypeSignature.TypeParameter;
import org.pangrova.types.primitive.VarcharType;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ArrowJsonRowImageTest {
    @Test
    void standardJsonExtensionRetainsExactTextAndExplicitNullSeparatelyFromOrdinaryString() throws Exception {
        var json = new DeclaredType(new TypeSignature("JSON"), true, List.of());
        var varchar = new DeclaredType(VarcharType.UNBOUNDED.getTypeSignature(), true, List.of());
        var fields = List.of("document", "json_null", "sql_null", "ordinary");
        var declarations = List.of(json, json, json, varchar);
        var row = new DeclaredType(new TypeSignature("ROW", java.util.stream.IntStream.range(0, fields.size())
                .mapToObj(i -> TypeParameter.ofNamedType(fields.get(i), declarations.get(i).signature())).toList()),
                false, declarations);
        String original = "{ \"name\": \"中文\", \"rows\": [2, 1.2300, null] }";
        var members = new LinkedHashMap<String, Object>();
        members.put("document", original);
        members.put("json_null", "null");
        members.put("sql_null", null);
        members.put("ordinary", original);
        // Read using the actual Arrow standard extension, not a self-defined JSON codec.
        JsonType.ensureRegistered();
        try (var allocator = new RootAllocator(4L * 1024 * 1024)) {
            var output = new ByteArrayOutputStream();
            ArrowRowImageWriter.write(row, members, allocator, output);
            try (var input = new ArrowStreamReader(new ByteArrayInputStream(output.toByteArray()), allocator)) {
                assertThat(input.loadNextBatch()).isTrue();
                var root = input.getVectorSchemaRoot();
                var document = root.getVector("document");
                assertThat(document.getField().getType()).isInstanceOf(JsonType.class);
                assertThat(((JsonType) document.getField().getType()).storageType()).isEqualTo(ArrowType.Utf8.INSTANCE);
                assertThat(document.getObject(0).toString().getBytes(StandardCharsets.UTF_8))
                        .isEqualTo(original.getBytes(StandardCharsets.UTF_8));
                assertThat(root.getVector("json_null").getObject(0).toString()).isEqualTo("null");
                assertThat(root.getVector("sql_null").isNull(0)).isTrue();
                assertThat(root.getVector("ordinary").getField().getType()).isEqualTo(ArrowType.Utf8.INSTANCE);
                assertThat(root.getVector("ordinary").getObject(0).toString()).isEqualTo(original);
                assertThat(input.loadNextBatch()).isFalse();
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }
}
