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
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DebeziumConnectMapTest {
    private static final Schema DECIMAL = Decimal.builder(6).optional().build();
    private static final Schema SOURCE = SchemaBuilder.struct().field("db", Schema.STRING_SCHEMA)
            .field("table", Schema.STRING_SCHEMA).field("ts_ms", Schema.INT64_SCHEMA).build();

    @ParameterizedTest
    @ValueSource(strings = {"BASE64", "NUMERIC"})
    void officialNumericMapKeysAndNestedLogicalValuesSurviveBothImages(String format) {
        Schema nested = SchemaBuilder.struct().optional().field("amount", DECIMAL)
                .field("valid", Schema.OPTIONAL_BOOLEAN_SCHEMA).build();
        Schema row = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA)
                .field("weights", SchemaBuilder.map(Schema.INT32_SCHEMA, nested).optional().build()).build();
        var old = nestedMap(nested, new BigDecimal("-1234567890123456.120000"));
        var next = nestedMap(nested, new BigDecimal("1234567890123456.123400"));
        byte[] payload = encode(row, new Struct(row).put("id", 2L).put("weights", old),
                new Struct(row).put("id", 2L).put("weights", next), "u", format);
        var event = decode(payload);
        assertThat(event.operation()).isEqualTo(CdcOperation.UPDATE);
        assertThat(event.before().get("weights")).isEqualTo(expected(new BigDecimal("-1234567890123456.120000")));
        assertThat(event.after().get("weights")).isEqualTo(expected(new BigDecimal("1234567890123456.123400")));
    }

    @Test
    void officialProducerKeepsNumericKeysNullableValuesAndEmptyMap() {
        var populated = decode(publicationMessage(2L));
        var empty = decode(publicationMessage(3L));
        assertThat(populated.operation()).isEqualTo(CdcOperation.INSERT);
        var expected = new LinkedHashMap<Integer, BigDecimal>();
        expected.put(4, new BigDecimal("1234567890123456.123400"));
        expected.put(9, null);
        assertThat(populated.after().get("weights")).isEqualTo(expected);
        assertThat(empty.after().get("weights")).isEqualTo(Map.of());
    }

    /** Ordinary SDK-generated fixture for the durable publication tests. */
    static byte[] publicationMessage(long id) {
        Schema row = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA)
                .field("weights", SchemaBuilder.map(Schema.INT32_SCHEMA, DECIMAL).optional().build()).build();
        var weights = new LinkedHashMap<Integer, BigDecimal>();
        if (id == 2L) {
            weights.put(4, new BigDecimal("1234567890123456.123400"));
            weights.put(9, null);
        }
        return encode(row, null, new Struct(row).put("id", id).put("weights", weights), "c", "BASE64");
    }

    @Test
    void officialDoubleMapKeepsDistinctKeysBeforeTargetNarrowing() {
        var good = decode(floatMapPublicationMessage(2L));
        var collidingAtDestination = decode(floatMapPublicationMessage(4L));
        Map<?, ?> source = (Map<?, ?>) collidingAtDestination.after().get("weights");
        assertThat(source).hasSize(2);
        assertThat(source.keySet()).allSatisfy(key -> assertThat(key).isInstanceOf(Number.class));
        assertThat(source.entrySet()).anySatisfy(entry -> {
            assertThat(((Number) entry.getKey()).doubleValue()).isEqualTo(16_777_216d);
            assertThat(entry.getValue()).isNull();
        }).anySatisfy(entry -> {
            assertThat(((Number) entry.getKey()).doubleValue()).isEqualTo(16_777_217d);
            assertThat(entry.getValue()).isEqualTo("distinct");
        });
        assertThat((Map<?, ?>) good.after().get("weights")).hasSize(2);
    }

    /** Producer-side DOUBLE keys remain distinct until the destination's FLOAT conversion. */
    static byte[] floatMapPublicationMessage(long id) {
        Schema row = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA)
                .field("weights", SchemaBuilder.map(Schema.FLOAT64_SCHEMA, Schema.OPTIONAL_STRING_SCHEMA)
                        .optional().build()).build();
        var weights = new LinkedHashMap<Double, String>();
        if (id != 3L) {
            weights.put(16_777_216d, null);
            weights.put(id == 4L ? 16_777_217d : 16_777_218d, "distinct");
        }
        return encode(row, null, new Struct(row).put("id", id).put("weights", weights), "c", "BASE64");
    }

    private static Map<Integer, Struct> nestedMap(Schema schema, BigDecimal amount) {
        var weights = new LinkedHashMap<Integer, Struct>();
        weights.put(4, new Struct(schema).put("amount", amount).put("valid", true));
        weights.put(9, null);
        return weights;
    }

    private static Map<Integer, Map<String, Object>> expected(BigDecimal amount) {
        var entries = new LinkedHashMap<Integer, Map<String, Object>>();
        entries.put(4, Map.of("amount", amount, "valid", true));
        entries.put(9, null);
        return entries;
    }

    private static org.pangrova.streaming.api.cdc.CdcEnvelope decode(byte[] payload) {
        return new DebeziumJsonConverter().decode(new SourceRecord("fixture", 0, 1, new byte[] {1},
                payload, 0)).envelopes().get(0);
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
}
