package org.pangrova.streaming.format.debezium;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.source.SourceRecord;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DebeziumConnectBinaryTest {

    private static final int PAYLOAD_BYTES = 131_073;

    @Test
    void officialBytesAndNestedBytesKeepOriginalContentAndIndependentReadViews() {
        var event = new DebeziumJsonConverter().decode(new SourceRecord("fixture", 0, 1, new byte[] {1},
                publicationMessage(), 0)).envelopes().get(0);
        assertImage(event.before(), 1);
        assertImage(event.after(), 2);
        ByteBuffer first = (ByteBuffer) event.after().get("payload");
        assertThat(first.isReadOnly()).isTrue();
        first.position(10);
        assertThat(((ByteBuffer) event.after().get("payload")).remaining()).isEqualTo(PAYLOAD_BYTES);
        var firstNested = (ByteBuffer) ((List<?>) event.after().toMap().get("nested")).get(0);
        assertThat(firstNested.isReadOnly()).isTrue();
        firstNested.position(1);
        var nextNested = (ByteBuffer) ((List<?>) event.after().toMap().get("nested")).get(0);
        assertThat(nextNested.remaining()).isEqualTo(5);
        assertImage(event.after(), 2);
    }

    @Test
    void officialConnectEncodingOfDebeziumBitsKeepsExactByteSetsAndNulls() {
        var two = new DebeziumJsonConverter().decode(new SourceRecord("fixture", 0, 1, new byte[] {1},
                namedBitsPublicationMessage(2L), 0)).envelopes().get(0).after();
        assertThat(bytes(two.get("payload"))).containsExactly(bitsPayload());
        assertThat(two.get("note")).isEqualTo("中文 café");
        assertThat(two.get("raw_text")).isEqualTo("café");
        var three = new DebeziumJsonConverter().decode(new SourceRecord("fixture", 0, 2, new byte[] {1},
                namedBitsPublicationMessage(3L), 0)).envelopes().get(0).after();
        assertThat(bytes(three.get("payload"))).isEmpty();
        assertThat(three.get("note")).isNull();
        assertThat(three.get("raw_text")).isNull();
        var missing = new DebeziumJsonConverter().decode(new SourceRecord("fixture", 0, 3, new byte[] {1},
                namedBitsPublicationMessage(4L), 0)).envelopes().get(0).after();
        assertThat(missing.get("payload")).isNull();
        byte[] unknown = namedBitsPublicationMessage(2L, "vendor.unknown.LogicalBytes");
        var preserved = new DebeziumJsonConverter().decode(new SourceRecord("fixture", 0, 4, new byte[] {1},
                unknown, 0)).envelopes().get(0).after();
        assertThat(preserved.get("payload")).isInstanceOf(String.class);
    }

    // Debezium Bits.schema(40) declares named bytes and a maximum bit count.
    // Its encoding is BitSet.toByteArray(); the released Connect serializer
    // produces the exact wire schema/body without a hand-authored Base64 fixture.
    static byte[] namedBitsPublicationMessage(long id) {
        return namedBitsPublicationMessage(id, "io.debezium.data.Bits");
    }

    private static byte[] namedBitsPublicationMessage(long id, String name) {
        Schema bits = SchemaBuilder.bytes().name(name).version(1)
                .parameter("length", "40").optional().build();
        Schema row = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA)
                .field("payload", bits).field("note", Schema.OPTIONAL_STRING_SCHEMA)
                .field("raw_text", Schema.OPTIONAL_STRING_SCHEMA).build();
        Schema source = SchemaBuilder.struct().field("db", Schema.STRING_SCHEMA)
                .field("table", Schema.STRING_SCHEMA).field("ts_ms", Schema.INT64_SCHEMA).build();
        Schema envelope = SchemaBuilder.struct().field("before", row).field("after", row)
                .field("source", source).field("op", Schema.STRING_SCHEMA).build();
        var image = new Struct(row).put("id", id).put("payload",
                id == 2L ? bitsPayload() : id == 3L ? new byte[0] : null)
                .put("note", id == 2L ? "中文 café" : null)
                .put("raw_text", id == 2L ? "café" : null);
        var message = new Struct(envelope).put("before", null).put("after", image)
                .put("source", new Struct(source).put("db", "raw").put("table", "events")
                        .put("ts_ms", 1700000000000L)).put("op", "c");
        try (var converter = new JsonConverter()) {
            converter.configure(Map.of("schemas.enable", true), false);
            return converter.fromConnectData("fixture", envelope, message);
        }
    }

    private static byte[] bitsPayload() {
        return BitSet.valueOf(new byte[] {0, 0x7f, (byte) 0x80, (byte) 0xe9, (byte) 0xff}).toByteArray();
    }

    @Test
    void rowOwnsCallerBytesAndTheOriginalVisibleBufferWindow() {
        byte[] raw = {1, 2, 3, 4};
        var window = ByteBuffer.wrap(raw);
        window.position(1).limit(3);
        CdcRow row = CdcRow.of(Map.of("array", raw, "window", window));
        raw[1] = 9;
        assertThat(bytes(row.get("array"))).containsExactly(1, 2, 3, 4);
        assertThat(bytes(row.get("window"))).containsExactly(2, 3);
        assertThat(window.position()).isEqualTo(1);
    }

    static byte[] publicationMessage() {
        Schema row = SchemaBuilder.struct().optional()
                .field("payload", Schema.BYTES_SCHEMA).field("empty", Schema.BYTES_SCHEMA)
                .field("nested", SchemaBuilder.array(Schema.OPTIONAL_BYTES_SCHEMA).build())
                .field("objects", SchemaBuilder.map(Schema.STRING_SCHEMA, Schema.OPTIONAL_BYTES_SCHEMA).build())
                .field("plain_text", Schema.STRING_SCHEMA).build();
        Schema source = SchemaBuilder.struct().field("db", Schema.STRING_SCHEMA)
                .field("table", Schema.STRING_SCHEMA).field("ts_ms", Schema.INT64_SCHEMA).build();
        Schema envelope = SchemaBuilder.struct().field("before", row).field("after", row)
                .field("source", source).field("op", Schema.STRING_SCHEMA).build();
        Struct payload = new Struct(envelope).put("before", image(row, 1)).put("after", image(row, 2))
                .put("source", new Struct(source).put("db", "raw").put("table", "events")
                        .put("ts_ms", 1700000000000L)).put("op", "u");
        try (var converter = new JsonConverter()) {
            converter.configure(Map.of("schemas.enable", true), false);
            return converter.fromConnectData("fixture", envelope, payload);
        }
    }

    private static Struct image(Schema row, int seed) {
        var nested = Arrays.asList(payload(5, seed), null);
        var objects = new LinkedHashMap<String, byte[]>();
        objects.put("frame", payload(9, seed));
        objects.put("missing", null);
        return new Struct(row).put("payload", payload(PAYLOAD_BYTES, seed)).put("empty", new byte[0])
                .put("nested", nested).put("objects", objects).put("plain_text", "AAE=");
    }

    private static void assertImage(CdcRow row, int seed) {
        assertThat(bytes(row.get("payload"))).isEqualTo(payload(PAYLOAD_BYTES, seed));
        assertThat(bytes(row.get("empty"))).isEmpty();
        var nested = (List<?>) row.get("nested");
        assertThat(bytes(nested.get(0))).isEqualTo(payload(5, seed));
        assertThat(nested.get(1)).isNull();
        var objects = (Map<?, ?>) row.get("objects");
        assertThat(bytes(objects.get("frame"))).isEqualTo(payload(9, seed));
        assertThat(objects.get("missing")).isNull();
        assertThat(row.get("plain_text")).isEqualTo("AAE=");
    }

    private static byte[] payload(int size, int seed) {
        byte[] bytes = new byte[size];
        for (int index = 0; index < size; index++) {
            bytes[index] = (byte) (index + seed);
        }
        return bytes;
    }

    private static byte[] bytes(Object raw) {
        var view = ((ByteBuffer) raw).duplicate();
        byte[] bytes = new byte[view.remaining()];
        view.get(bytes);
        return bytes;
    }
}
