package org.pangrova.streaming.format.debezium;

import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Time;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.json.JsonConverter;
import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.source.SourceRecord;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DebeziumConnectTemporalTest {

    private static final String MICRO_TIMESTAMP = "io.debezium.time.MicroTimestamp";
    private static final long POSITIVE_MICROS = 1_529_507_596_945_104L;

    @Test
    void officialJsonConverterPreservesDeclaredTemporalUnitsAndNegativeEpochs() {
        var event = new DebeziumJsonConverter().decode(new SourceRecord("fixture", 0, 1, new byte[] {1},
                publicationMessage(), 0)).envelopes().get(0);
        assertThat(event.operation()).isEqualTo(CdcOperation.UPDATE);
        assertThat(event.before().get("connect_date")).isEqualTo(LocalDate.of(1969, 12, 31));
        assertThat(event.after().get("source_date")).isEqualTo(LocalDate.of(1969, 12, 31));
        assertThat(event.after().get("connect_time")).isEqualTo(LocalTime.of(12, 34, 56, 789_000_000));
        assertThat(event.after().get("source_time")).isEqualTo(LocalTime.of(12, 34, 56, 789_000_000));
        assertThat(event.before().get("connect_timestamp")).isEqualTo(
                LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_000_000));
        assertThat(event.before().get("millis")).isEqualTo(
                LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_000_000));
        assertThat(event.before().get("micros")).isEqualTo(
                LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_000));
        assertThat(event.before().get("nanos")).isEqualTo(
                LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_999));
        assertThat(event.after().get("micros")).isEqualTo(LocalDateTime.of(2018, 6, 20, 15, 13, 16, 945_104_000));
        assertThat(event.after().get("nanos")).isEqualTo(LocalDateTime.of(2018, 6, 20, 15, 13, 16, 945_104_123));
        assertThat(event.after().get("nested")).isEqualTo(
                Arrays.asList(LocalDateTime.of(2018, 6, 20, 15, 13, 16, 945_104_000), null));
        assertThat(event.after().get("raw_number")).isEqualTo(POSITIVE_MICROS);
        assertThat(event.after().get("raw_text")).isEqualTo("2018-06-20T15:13:16.945104");
    }

    static byte[] publicationMessage() {
        Schema micros = SchemaBuilder.int64().name(MICRO_TIMESTAMP).optional().build();
        Schema row = SchemaBuilder.struct().optional()
                .field("connect_date", Date.SCHEMA)
                .field("source_date", SchemaBuilder.int32().name("io.debezium.time.Date").build())
                .field("connect_time", Time.SCHEMA)
                .field("source_time", SchemaBuilder.int32().name("io.debezium.time.Time").build())
                .field("connect_timestamp", Timestamp.SCHEMA)
                .field("millis", SchemaBuilder.int64().name("io.debezium.time.Timestamp").build())
                .field("micros", micros)
                .field("nanos", SchemaBuilder.int64().name("io.debezium.time.NanoTimestamp").build())
                .field("nested", SchemaBuilder.array(micros).build())
                .field("raw_number", Schema.INT64_SCHEMA).field("raw_text", Schema.STRING_SCHEMA).build();
        Schema source = SchemaBuilder.struct().field("db", Schema.STRING_SCHEMA)
                .field("table", Schema.STRING_SCHEMA).field("ts_ms", Schema.INT64_SCHEMA).build();
        Schema envelope = SchemaBuilder.struct().field("before", row).field("after", row)
                .field("source", source).field("op", Schema.STRING_SCHEMA).build();
        var payload = new Struct(envelope).put("before", image(row, -1L, -1L, -1L))
                .put("after", image(row, 1_529_507_596_945L, POSITIVE_MICROS, 1_529_507_596_945_104_123L))
                .put("source", new Struct(source).put("db", "raw").put("table", "events")
                        .put("ts_ms", 1700000000000L)).put("op", "u");
        try (var converter = new JsonConverter()) {
            converter.configure(Map.of("schemas.enable", true), false);
            return converter.fromConnectData("fixture", envelope, payload);
        }
    }

    private static Struct image(Schema row, long millis, long micros, long nanos) {
        var date = java.util.Date.from(LocalDate.of(1969, 12, 31).atStartOfDay().toInstant(ZoneOffset.UTC));
        var time = java.util.Date.from(Instant.EPOCH.plusMillis(45_296_789L));
        return new Struct(row).put("connect_date", date).put("source_date", -1)
                .put("connect_time", time).put("source_time", 45_296_789)
                .put("connect_timestamp", java.util.Date.from(Instant.ofEpochMilli(millis)))
                .put("millis", millis).put("micros", micros).put("nanos", nanos)
                .put("nested", Arrays.asList(micros, null))
                .put("raw_number", POSITIVE_MICROS).put("raw_text", "2018-06-20T15:13:16.945104");
    }
}
