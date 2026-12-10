package org.pangrova.streaming.format.debezium;

import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;
import org.pangrova.streaming.api.source.SourceRecord;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DebeziumConnectFloatingTest {
    private static final Schema SOURCE = SchemaBuilder.struct().field("db", Schema.STRING_SCHEMA)
            .field("table", Schema.STRING_SCHEMA).field("ts_ms", Schema.INT64_SCHEMA).build();

    @Test
    void actualConnectTypesRetainTheBinaryValueSignedZeroAndDeclaredDecimal() {
        for (long id : new long[]{2L, 3L}) {
            var event = decode(publicationMessage(id, false));
            var row = event.after();
            assertThat(row.get("floating_long")).isEqualTo(id == 2 ? 0x1.0p62 : -0x1.0p63);
            assertThat(row.get("floating_decimal")).isEqualTo(0x1.0p62);
            assertThat(row.get("fraction")).isEqualTo(id == 2 ? 0.5d : 12.5d);
            assertThat(row.get("float_widen")).isEqualTo(0.1f);
            assertThat(row.get("exact_decimal")).isEqualTo(new BigDecimal("2.345600"));
            assertThat(Double.doubleToRawLongBits((Double) row.get("signed_zero"))).isEqualTo(Long.MIN_VALUE);
            var nested = (List<?>) row.get("nested");
            assertThat(nested.get(0)).isEqualTo(0.1f);
            assertThat(Float.floatToRawIntBits((Float) nested.get(1))).isEqualTo(Integer.MIN_VALUE);
            assertThat(nested.get(2)).isNull();
        }
    }

    @Test
    void typedMapAndStructPathsPreserveDistinctKeysAndEscapedMemberNames() {
        Schema values = SchemaBuilder.struct().field("x/~", Schema.FLOAT64_SCHEMA)
                .field("ratio", Schema.FLOAT32_SCHEMA).build();
        Schema row = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA)
                .field("map", SchemaBuilder.map(Schema.FLOAT32_SCHEMA, Schema.OPTIONAL_STRING_SCHEMA))
                .field("nested", SchemaBuilder.map(Schema.STRING_SCHEMA, values)).build();
        var map = new LinkedHashMap<Float, String>();
        map.put(-0.0f, "negative");
        map.put(0.0f, "positive");
        Struct item = new Struct(values).put("x/~", -0.0d).put("ratio", Float.MIN_VALUE);
        var value = new Struct(row).put("id", 3L).put("map", map).put("nested", Map.of("a/~", item));
        var event = decode(encode(row, value, "NUMERIC"));
        var decoded = (Map<?, ?>) event.after().get("map");
        assertThat(decoded).hasSize(2);
        assertThat(decoded.get(-0.0f)).isEqualTo("negative");
        assertThat(decoded.get(0.0f)).isEqualTo("positive");
        var outer = (Map<?, ?>) event.after().get("nested");
        var inner = (Map<?, ?>) outer.get("a/~");
        assertThat(Double.doubleToRawLongBits((Double) inner.get("x/~"))).isEqualTo(Long.MIN_VALUE);
        assertThat(inner.get("ratio")).isEqualTo(Float.MIN_VALUE);
    }

    @Test
    void beforeAndAfterImagesIndependentlyRestoreTheDeclaredBinaryDomain() {
        Schema row = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA)
                .field("ratio", Schema.FLOAT32_SCHEMA).field("weight", Schema.FLOAT64_SCHEMA).build();
        var before = new Struct(row).put("id", 2L).put("ratio", -0.0f).put("weight", 0x1.0p62);
        var after = new Struct(row).put("id", 2L).put("ratio", 0.0f).put("weight", -0x1.0p63);
        var event = decode(encode(row, before, after, "u", "NUMERIC"));
        assertThat(Float.floatToRawIntBits((Float) event.before().get("ratio"))).isEqualTo(Integer.MIN_VALUE);
        assertThat(Float.floatToRawIntBits((Float) event.after().get("ratio"))).isZero();
        assertThat(event.before().get("weight")).isEqualTo(0x1.0p62);
        assertThat(event.after().get("weight")).isEqualTo(-0x1.0p63);
    }

    @Test
    void numericLogicalDecimalAndSchemaLessValuesRemainExactDecimal() {
        Schema row = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA)
                .field("ratio", Decimal.schema(6)).build();
        var value = new Struct(row).put("id", 2L).put("ratio", new BigDecimal("0.100000"));
        assertThat(decode(encode(row, value, "NUMERIC")).after().get("ratio"))
                .isEqualTo(new BigDecimal("0.100000"));
        byte[] schemaLess = """
                {"before":null,"after":{"ratio":0.100000},"op":"c",
                 "source":{"db":"raw","table":"events","ts_ms":1700000000000}}
                """.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertThat(decode(schemaLess).after().get("ratio")).isEqualTo(new BigDecimal("0.100000"));
    }

    @Test
    void nonFiniteTextRemainsOutsideTheExistingNumericDomain() {
        Schema row = SchemaBuilder.struct().optional().field("ratio", Schema.FLOAT64_SCHEMA).build();
        for (double nonFinite : new double[]{Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY}) {
            var value = new Struct(row).put("ratio", nonFinite);
            assertThatThrownBy(() -> decode(encode(row, value, "BASE64")))
                    .isInstanceOf(CdcRecordConversionException.class).hasMessageContaining("finite numeric");
        }
    }

    /** Generates ordinary exact and nonrepresentable destination values with real Connect JSON schemas. */
    static byte[] publicationMessage(long id, boolean reject) {
        Schema row = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA)
                .field("floating_long", Schema.FLOAT64_SCHEMA)
                .field("floating_decimal", Schema.FLOAT64_SCHEMA)
                .field("fraction", Schema.FLOAT64_SCHEMA)
                .field("float_widen", Schema.FLOAT32_SCHEMA)
                .field("exact_decimal", Decimal.schema(6))
                .field("signed_zero", Schema.FLOAT64_SCHEMA)
                .field("nested", SchemaBuilder.array(Schema.OPTIONAL_FLOAT32_SCHEMA)).build();
        var value = new Struct(row).put("id", id)
                .put("floating_long", id == 2 ? 0x1.0p62 : -0x1.0p63)
                .put("floating_decimal", 0x1.0p62)
                .put("fraction", reject ? 0.1d : id == 2 ? 0.5d : 12.5d)
                .put("float_widen", 0.1f).put("exact_decimal", new BigDecimal("2.345600"))
                .put("signed_zero", -0.0d)
                .put("nested", java.util.Arrays.asList(0.1f, -0.0f, null));
        return encode(row, value, "BASE64");
    }

    private static byte[] encode(Schema row, Struct after, String format) {
        return encode(row, null, after, "c", format);
    }

    private static byte[] encode(Schema row, Struct before, Struct after, String operation, String format) {
        Schema envelope = SchemaBuilder.struct().field("before", row).field("after", row)
                .field("source", SOURCE).field("op", Schema.STRING_SCHEMA).build();
        Struct payload = new Struct(envelope).put("before", before).put("after", after)
                .put("source", new Struct(SOURCE).put("db", "raw").put("table", "events").put("ts_ms", 1700000000000L))
                .put("op", operation);
        try (var converter = new JsonConverter()) {
            converter.configure(Map.of("schemas.enable", true, "decimal.format", format), false);
            return converter.fromConnectData("fixture", envelope, payload);
        }
    }

    private static CdcEnvelope decode(byte[] bytes) {
        return new DebeziumJsonConverter().decode(new SourceRecord("fixture", 0, 1, new byte[]{1}, bytes, 0))
                .envelopes().get(0);
    }
}
