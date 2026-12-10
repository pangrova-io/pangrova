package org.pangrova.streaming.format.debezium;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.source.SourceRecord;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DebeziumConnectNestedDefaultTest {
    private static final Schema SOURCE = SchemaBuilder.struct().field("db", Schema.STRING_SCHEMA)
            .field("table", Schema.STRING_SCHEMA).field("ts_ms", Schema.INT64_SCHEMA).build();

    /** Generates each source schema version using the official Kafka Connect producer. */
    static byte[] publicationMessage(long id) {
        var profileBuilder = SchemaBuilder.struct().field("count", Schema.INT32_SCHEMA);
        if (id != 2) {
            profileBuilder.field("label", Schema.OPTIONAL_STRING_SCHEMA);
        }
        Schema profile = profileBuilder.build();
        Schema row = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA)
                .field("profile", profile).build();
        var nested = new Struct(profile).put("count", 7);
        if (id != 2) {
            nested.put("label", id == 3 ? null : "actual");
        }
        var value = new Struct(row).put("id", id).put("profile", nested);
        Schema envelope = SchemaBuilder.struct().field("before", row).field("after", row)
                .field("source", SOURCE).field("op", Schema.STRING_SCHEMA).build();
        Struct payload = new Struct(envelope).put("before", null).put("after", value)
                .put("source", new Struct(SOURCE).put("db", "raw").put("table", "events").put("ts_ms", 1700000000000L))
                .put("op", "c");
        try (var converter = new JsonConverter()) {
            converter.configure(Map.of("schemas.enable", true), false);
            return converter.fromConnectData("fixture", envelope, payload);
        }
    }

    @Test
    void officialSourcePreservesTheDifferenceBetweenMissingNestedValueAndExplicitNull() {
        for (long id : new long[]{2, 3, 4}) {
            var event = new DebeziumJsonConverter().decode(new SourceRecord("fixture", 0, 1, new byte[]{1},
                    publicationMessage(id), 0)).envelopes().get(0);
            var nested = (Map<?, ?>) event.after().get("profile");
            assertThat(nested.get("count")).isEqualTo(7);
            assertThat(nested.containsKey("label")).isEqualTo(id != 2);
            assertThat(nested.get("label")).isEqualTo(id == 4 ? "actual" : null);
        }
    }
}
