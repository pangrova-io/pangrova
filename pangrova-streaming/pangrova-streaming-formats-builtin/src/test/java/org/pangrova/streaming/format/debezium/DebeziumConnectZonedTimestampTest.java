package org.pangrova.streaming.format.debezium;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.source.SourceRecord;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DebeziumConnectZonedTimestampTest {

    private static final Schema ZONED = SchemaBuilder.string()
            .name("io.debezium.time.ZonedTimestamp").optional().build();
    private static final Schema SOURCE = SchemaBuilder.struct().field("db", Schema.STRING_SCHEMA)
            .field("table", Schema.STRING_SCHEMA).field("ts_ms", Schema.INT64_SCHEMA).build();
    private static final Schema ROW = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA)
            .field("instant", ZONED).field("raw_text", Schema.OPTIONAL_STRING_SCHEMA)
            .field("nested", SchemaBuilder.array(ZONED).optional().build()).build();

    @Test
    void officialZonedLogicalDeclarationPreservesOffsetInstantAndNegativeEpoch() {
        var before = image(2L, "1970-01-01T00:59:59.999999+01:00");
        var after = image(2L, "2018-06-20T17:13:16.945104+02:00");
        var event = decode(encode(before, after, "u"));

        assertThat(event.operation()).isEqualTo(CdcOperation.UPDATE);
        assertThat(event.before().get("instant"))
                .isEqualTo(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_000));
        var expected = LocalDateTime.of(2018, 6, 20, 15, 13, 16, 945_104_000);
        assertThat(event.after().get("instant")).isEqualTo(expected);
        assertThat(event.after().get("nested")).isEqualTo(Arrays.asList(expected, null));
        assertThat(event.after().get("raw_text")).isEqualTo("2018-06-20T17:13:16.945104+02:00");
    }

    @Test
    void ordinaryUtcSourceAndExplicitNullStayExact() {
        var inserted = decode(publicationMessage(2L, "2018-06-20T15:13:16.945104123Z"));
        var empty = decode(publicationMessage(3L, null));
        assertThat(inserted.operation()).isEqualTo(CdcOperation.INSERT);
        assertThat(inserted.after().get("instant"))
                .isEqualTo(LocalDateTime.of(2018, 6, 20, 15, 13, 16, 945_104_123));
        assertThat(empty.after().get("instant")).isNull();
        assertThat(empty.after().get("nested")).isNull();
    }

    static byte[] publicationMessage(long id, String timestamp) {
        return encode(null, image(id, timestamp), "c");
    }

    private static Struct image(long id, String timestamp) {
        return new Struct(ROW).put("id", id).put("instant", timestamp).put("raw_text", timestamp)
                .put("nested", timestamp == null ? null : Arrays.asList(timestamp, null));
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
