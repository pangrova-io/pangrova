package org.pangrova.streaming.format.debezium;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.source.SourceRecord;

import java.time.LocalTime;
import java.util.Arrays;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DebeziumConnectTimeOfDayTest {

    private static final Schema MICRO_TIME = SchemaBuilder.int64()
            .name("io.debezium.time.MicroTime").optional().build();
    private static final Schema NANO_TIME = SchemaBuilder.int64()
            .name("io.debezium.time.NanoTime").optional().build();
    private static final Schema SOURCE = SchemaBuilder.struct().field("db", Schema.STRING_SCHEMA)
            .field("table", Schema.STRING_SCHEMA).field("ts_ms", Schema.INT64_SCHEMA).build();
    private static final Schema ROW = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA)
            .field("time_micros", MICRO_TIME).field("time_nanos", NANO_TIME)
            .field("untyped", Schema.INT64_SCHEMA).field("nested", SchemaBuilder.array(MICRO_TIME).optional().build())
            .build();

    @Test
    void officialTimeOfDaySchemasPreserveBothImagesAndNestedNulls() {
        long micros = 45_296_789_123L;
        long nanos = 45_296_789_123_456L;
        var before = image(2L, 0L, 0L, 0L);
        var after = image(2L, micros, nanos, micros);
        var event = decode(encode(before, after, "u"));

        assertThat(event.operation()).isEqualTo(CdcOperation.UPDATE);
        assertThat(event.before().get("time_micros")).isEqualTo(LocalTime.MIDNIGHT);
        assertThat(event.before().get("time_nanos")).isEqualTo(LocalTime.MIDNIGHT);
        assertThat(event.after().get("time_micros")).isEqualTo(LocalTime.ofNanoOfDay(micros * 1000));
        assertThat(event.after().get("time_nanos")).isEqualTo(LocalTime.ofNanoOfDay(nanos));
        assertThat(event.after().get("untyped")).isEqualTo(micros);
        assertThat(event.after().get("nested"))
                .isEqualTo(Arrays.asList(LocalTime.ofNanoOfDay(micros * 1000), null));
    }

    @Test
    void officialTimeOfDaySchemasPreserveAnOrdinaryInsertAndNullTime() {
        var inserted = decode(publicationMessage(
                2L, 86_399_999_999L, 86_399_999_999_000L, 1_529_507_596_945_104L));
        var empty = decode(publicationMessage(3L, null, null, 42L));
        assertThat(inserted.operation()).isEqualTo(CdcOperation.INSERT);
        assertThat(inserted.after().get("time_micros")).isEqualTo(LocalTime.of(23, 59, 59, 999_999_000));
        assertThat(inserted.after().get("time_nanos")).isEqualTo(LocalTime.of(23, 59, 59, 999_999_000));
        assertThat(inserted.after().get("untyped")).isEqualTo(1_529_507_596_945_104L);
        assertThat(empty.after().get("time_micros")).isNull();
        assertThat(empty.after().get("time_nanos")).isNull();
        assertThat(empty.after().get("nested")).isNull();
    }

    static byte[] publicationMessage(long id, Long micros, Long nanos, long untyped) {
        return encode(null, image(id, micros, nanos, untyped), "c");
    }

    private static Struct image(long id, Long micros, Long nanos, long untyped) {
        return new Struct(ROW).put("id", id).put("time_micros", micros).put("time_nanos", nanos)
                .put("untyped", untyped).put("nested", micros == null ? null : Arrays.asList(micros, null));
    }

    private static org.pangrova.streaming.api.cdc.CdcEnvelope decode(byte[] message) {
        return new DebeziumJsonConverter().decode(new SourceRecord("fixture", 0, 1, new byte[] {1},
                message, 0)).envelopes().get(0);
    }

    private static byte[] encode(Struct before, Struct after, String op) {
        Schema envelope = SchemaBuilder.struct().field("before", ROW).field("after", ROW)
                .field("source", SOURCE).field("op", Schema.STRING_SCHEMA).build();
        Struct payload = new Struct(envelope).put("before", before).put("after", after)
                .put("source", new Struct(SOURCE).put("db", "raw").put("table", "events")
                        .put("ts_ms", 1700000000000L)).put("op", op);
        try (var converter = new JsonConverter()) {
            converter.configure(Map.of("schemas.enable", true), false);
            return converter.fromConnectData("fixture", envelope, payload);
        }
    }
}
