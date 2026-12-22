package org.pangrova.streaming.format.debezium;

import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.source.SourceRecord;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DebeziumConnectDecimalTest {

    private static final Schema FIXED = Decimal.builder(6).optional().build();
    private static final Schema VARIABLE = SchemaBuilder.struct().name("io.debezium.data.VariableScaleDecimal")
            .optional().field("scale", Schema.INT32_SCHEMA).field("value", Schema.BYTES_SCHEMA).build();
    private static final Schema SOURCE = SchemaBuilder.struct().field("db", Schema.STRING_SCHEMA)
            .field("table", Schema.STRING_SCHEMA).field("ts_ms", Schema.INT64_SCHEMA).build();

    @ParameterizedTest
    @ValueSource(strings = {"BASE64", "NUMERIC"})
    void officialJsonConverterPreservesFixedAndVariableDecimalsInBeforeAfterAndNestedFields(String format) {
        Schema nested = SchemaBuilder.struct().field("x", FIXED).build();
        Schema row = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA).field("amount", FIXED)
                .field("variable", VARIABLE).field("label", Schema.STRING_SCHEMA)
                .field("values", SchemaBuilder.array(FIXED).build())
                .field("weights", SchemaBuilder.map(Schema.STRING_SCHEMA, FIXED).build())
                .field("pose", nested).build();
        BigDecimal original = new BigDecimal("-12345678901234567890.120000");
        BigDecimal updated = new BigDecimal("12345678901234567890.123400");
        var old = row(row, nested, original, new BigDecimal("1.2300"));
        var after = row(row, nested, updated, new BigDecimal("18446744073709551615"));
        byte[] actual = encode(row, old, after, "u", format);
        var event = new DebeziumJsonConverter().decode(new SourceRecord("fixture", 0, 1, new byte[] {1},
                actual, 0)).envelopes().get(0);
        assertThat(event.operation()).isEqualTo(CdcOperation.UPDATE);
        assertImage(event.before().toMap(), original, new BigDecimal("1.2300"));
        assertImage(event.after().toMap(), updated, new BigDecimal("18446744073709551615"));
    }

    @Test
    void officialProducerPublicationFixtureKeepsDecimalAndUnsignedValue() {
        var event = new DebeziumJsonConverter().decode(new SourceRecord("fixture", 0, 1, new byte[] {1},
                publicationMessage(), 0)).envelopes().get(0);
        assertThat(event.after().get("id")).isEqualTo(3);
        assertThat(event.after().get("amount").equals(new BigDecimal("12345678901234567890.123400"))).isTrue();
        assertThat(event.after().get("wide")).isEqualTo(new BigDecimal("18446744073709551615"));
        assertThat(event.after().get("tags")).isNull();
    }

    /** Generates the exact official producer record used by the SDK publication integration fixture. */
    static byte[] publicationMessage() {
        Schema pose = SchemaBuilder.struct().optional().field("x", Decimal.builder(18).optional().build())
                .field("valid", Schema.OPTIONAL_BOOLEAN_SCHEMA).build();
        Schema row = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA)
                .field("amount", FIXED).field("wide", VARIABLE)
                .field("tags", SchemaBuilder.array(Schema.OPTIONAL_STRING_SCHEMA).optional().build())
                .field("weights", SchemaBuilder.map(Schema.STRING_SCHEMA, FIXED).optional().build())
                .field("pose", pose).build();
        var value = new Struct(row).put("id", 3L).put("amount", new BigDecimal("12345678901234567890.123400"))
                .put("wide", variable(new BigDecimal("18446744073709551615")))
                .put("tags", null).put("weights", null).put("pose", null);
        return encode(row, null, value, "c", "BASE64");
    }

    @Test
    void officialConnectInt64KeepsCompleteIntegralValuesForDecimalDestinations() {
        for (long id : new long[]{2L, 3L}) {
            var event = new DebeziumJsonConverter().decode(new SourceRecord("fixture", 0, 1, new byte[]{1},
                    integralPublicationMessage(id), 0)).envelopes().get(0);
            assertThat(((Number) event.after().get("amount")).longValue())
                    .isEqualTo(id == 2L ? 42L : Long.MIN_VALUE);
            var weights = (Map<?, ?>) event.after().get("weights");
            assertThat(weights).hasSize(2);
            assertThat(((Number) weights.get(4)).longValue()).isEqualTo(Long.MAX_VALUE);
            assertThat(weights.containsKey(9)).isTrue();
            assertThat(weights.get(9)).isNull();
            assertThat(event.after().get("declared_decimal")).isEqualTo(new BigDecimal("1.230000"));
        }
    }

    /** Generates ordinary official INT64 inputs for exact target DECIMAL coercion. */
    static byte[] integralPublicationMessage(long id) {
        Schema row = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA)
                .field("amount", Schema.INT64_SCHEMA)
                .field("weights", SchemaBuilder.map(Schema.INT32_SCHEMA, Schema.OPTIONAL_INT64_SCHEMA).build())
                .field("declared_decimal", FIXED).build();
        var weights = new LinkedHashMap<Integer, Long>();
        weights.put(4, Long.MAX_VALUE);
        weights.put(9, null);
        var value = new Struct(row).put("id", id).put("amount", id == 2L ? 42L : Long.MIN_VALUE)
                .put("weights", weights).put("declared_decimal", new BigDecimal("1.230000"));
        return encode(row, null, value, "c", "BASE64");
    }

    private static Struct row(Schema schema, Schema nested, BigDecimal amount, BigDecimal variable) {
        var weights = new LinkedHashMap<String, BigDecimal>();
        weights.put("front", amount);
        weights.put("missing", null);
        return new Struct(schema).put("id", 2L).put("amount", amount).put("variable", variable(variable))
                .put("label", "AAE=").put("values", Arrays.asList(amount, null)).put("weights", weights)
                .put("pose", new Struct(nested).put("x", amount));
    }

    private static Struct variable(BigDecimal value) {
        return new Struct(VARIABLE).put("scale", value.scale()).put("value", value.unscaledValue().toByteArray());
    }

    private static byte[] encode(Schema row, Struct before, Struct after, String op, String format) {
        Schema envelope = SchemaBuilder.struct().field("before", row).field("after", row)
                .field("source", SOURCE).field("op", Schema.STRING_SCHEMA).build();
        Struct payload = new Struct(envelope).put("before", before).put("after", after)
                .put("source", new Struct(SOURCE).put("db", "raw").put("table", "events").put("ts_ms", 1700000000000L))
                .put("op", op);
        try (var converter = new JsonConverter()) {
            converter.configure(Map.of("schemas.enable", true, "decimal.format", format), false);
            return converter.fromConnectData("fixture", envelope, payload);
        }
    }

    private static void assertImage(Map<String, Object> image, BigDecimal amount, BigDecimal variable) {
        assertThat(image.get("amount").equals(amount)).isTrue();
        assertThat(image.get("variable").equals(variable)).isTrue();
        assertThat(image.get("label")).isEqualTo("AAE=");
        assertThat(image.get("values")).isEqualTo(Arrays.asList(amount, null));
        var weights = new LinkedHashMap<String, BigDecimal>();
        weights.put("front", amount);
        weights.put("missing", null);
        assertThat(image.get("weights")).isEqualTo(weights);
        assertThat(image.get("pose")).isEqualTo(Map.of("x", amount));
    }
}
