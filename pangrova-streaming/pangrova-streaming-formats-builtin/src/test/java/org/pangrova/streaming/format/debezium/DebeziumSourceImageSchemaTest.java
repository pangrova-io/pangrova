package org.pangrova.streaming.format.debezium;

import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Time;
import org.apache.kafka.connect.json.JsonConverter;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.types.DeclaredType;
import org.pangrova.types.TypeSignature;

import java.math.BigDecimal;
import java.time.LocalTime;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DebeziumSourceImageSchemaTest {
    @Test
    void officialConnectRecordCarriesDeclaredTypesEvenForNullImagesAndNestedValues() {
        Schema decimal = Decimal.builder(2).parameter("connect.decimal.precision", "18").optional().build();
        Schema nested = SchemaBuilder.struct().field("enabled", Schema.OPTIONAL_BOOLEAN_SCHEMA).build();
        Schema row = SchemaBuilder.struct().optional()
                .field("id", Schema.INT64_SCHEMA)
                .field("amount", decimal)
                .field("payload", Schema.OPTIONAL_BYTES_SCHEMA)
                .field("reading", Schema.FLOAT32_SCHEMA)
                .field("tags", SchemaBuilder.array(Schema.OPTIONAL_STRING_SCHEMA).build())
                .field("labels", SchemaBuilder.map(Schema.INT32_SCHEMA, Schema.OPTIONAL_STRING_SCHEMA).build())
                .field("nested", nested)
                .field("taken_at", SchemaBuilder.int64().name("io.debezium.time.NanoTimestamp").build())
                .build();
        var after = new Struct(row).put("id", 7L).put("amount", null)
                .put("payload", new byte[]{1, 2, 3}).put("reading", -0.0f).put("tags", List.of("one"))
                .put("labels", Map.of(1, "value")).put("nested", new Struct(nested).put("enabled", null))
                .put("taken_at", 1_529_507_596_945_104_123L);
        SourceRecord record = record(encode(row, null, after));
        var converter = new DebeziumJsonConverter();
        var decoded = converter.decode(record);
        assertThat(decoded.envelopes()).singleElement().satisfies(event -> {
            assertThat(event.before()).isNull();
            assertThat(event.after().containsColumn("amount")).isTrue();
            assertThat(event.after().get("amount")).isNull();
            assertThat(event.after().get("payload")).isInstanceOf(java.nio.ByteBuffer.class);
        });

        var observed = converter.observeImageSchema(record).orElseThrow()
                .requireRecord(record, decoded.envelopes().size());
        assertThat(observed.encodedRecordSha256()).isEqualTo(Sha256Digests.sha256Hex(record.value()));
        assertThat(observed.declarationSha256()).hasSize(64);
        DeclaredType declared = observed.envelopes().get(0).before();
        assertThat(declared).isEqualTo(observed.envelopes().get(0).after());
        assertThat(declared.signature().parameters()).extracting(TypeSignature.TypeParameter::fieldName)
                .containsExactly("id", "amount", "payload", "reading", "tags", "labels", "nested", "taken_at");
        assertThat(declared.children().get(1)).isEqualTo(new DeclaredType(
                new TypeSignature("DECIMAL", List.of(TypeSignature.TypeParameter.ofLong(18),
                        TypeSignature.TypeParameter.ofLong(2))), true, List.of()));
        assertThat(declared.children().get(2).signature().base()).isEqualTo("VARBINARY");
        assertThat(declared.children().get(3).signature().base()).isEqualTo("FLOAT");
        assertThat(declared.children().get(4).children()).singleElement()
                .satisfies(element -> assertThat(element.nullable()).isTrue());
        assertThat(declared.children().get(5).children()).hasSize(2);
        assertThat(declared.children().get(6).children()).singleElement()
                .satisfies(element -> assertThat(element.nullable()).isTrue());
        assertThat(declared.children().get(7).signature().parameters())
                .containsExactly(TypeSignature.TypeParameter.ofLong(9));
    }

    @Test
    void officialTimeDeclarationsBeforeAndAfterRetainTheirActualPrecision() {
        Schema row = SchemaBuilder.struct().optional()
                .field("captured", SchemaBuilder.int64().name("io.debezium.time.NanoTime").build())
                .field("micro", SchemaBuilder.int64().name("io.debezium.time.MicroTime").build())
                .field("milli", SchemaBuilder.int32().name("io.debezium.time.Time").build())
                .field("connect_time", Time.SCHEMA).build();
        long before = 45_296_123_456_789L;
        var record = record(encode(row, new Struct(row).put("captured", before)
                        .put("micro", 45_296_123_456L).put("milli", 45_296_123)
                        .put("connect_time", new java.util.Date(45_296_123)),
                new Struct(row).put("captured", before + 1)
                        .put("micro", 45_296_123_457L).put("milli", 45_296_124)
                        .put("connect_time", new java.util.Date(45_296_124))));
        var converter = new DebeziumJsonConverter();
        var event = converter.decode(record).envelopes().get(0);
        assertThat(event.before().get("captured")).isEqualTo(LocalTime.ofNanoOfDay(before));
        assertThat(event.after().get("captured")).isEqualTo(LocalTime.ofNanoOfDay(before + 1));
        assertThat(event.before().get("micro")).isEqualTo(LocalTime.ofNanoOfDay(45_296_123_456_000L));
        assertThat(event.after().get("micro")).isEqualTo(LocalTime.ofNanoOfDay(45_296_123_457_000L));
        assertThat(event.before().get("milli")).isEqualTo(LocalTime.ofNanoOfDay(45_296_123_000_000L));
        assertThat(event.after().get("milli")).isEqualTo(LocalTime.ofNanoOfDay(45_296_124_000_000L));
        assertThat(event.before().get("connect_time")).isEqualTo(event.before().get("milli"));
        assertThat(event.after().get("connect_time")).isEqualTo(event.after().get("milli"));
        var image = converter.observeImageSchema(record).orElseThrow();
        var pair = image.envelopes().get(0);
        assertThat(pair.before()).isEqualTo(pair.after());
        assertThat(pair.after().children()).extracting(DeclaredType::signature).containsExactly(
                time(9), time(6), time(3), time(3));
        assertThat(image.encodedRecordSha256()).isEqualTo(Sha256Digests.sha256Hex(record.value()));
    }

    @Test
    void officialUuidDeclarationIsDistinctFromAnOrdinaryTextColumn() {
        String before = "00112233-4455-6677-8899-aabbccddeeff";
        String after = "ff112233-4455-6677-8899-aabbccddeeff";
        Schema row = SchemaBuilder.struct().optional()
                .field("id", SchemaBuilder.string().name("io.debezium.data.Uuid").optional().build())
                .field("label", Schema.STRING_SCHEMA).build();
        var record = record(encode(row, new Struct(row).put("id", before).put("label", before),
                new Struct(row).put("id", after).put("label", after)));
        var converter = new DebeziumJsonConverter();
        var decoded = converter.decode(record).envelopes().get(0);
        // The original ordinary CDC transport stays STRING; only the independently observed image
        // declaration describes a semantic UUID.
        assertThat(decoded.before().get("id")).isEqualTo(before);
        assertThat(decoded.after().get("id")).isEqualTo(after);
        assertThat(decoded.after().get("label")).isEqualTo(after);
        var observed = converter.observeImageSchema(record).orElseThrow().requireRecord(record, 1);
        assertThat(observed.envelopes().get(0).before()).isEqualTo(observed.envelopes().get(0).after());
        var fields = observed.envelopes().get(0).after().children();
        assertThat(fields.get(0)).isEqualTo(new DeclaredType(new TypeSignature("UUID"), true, List.of()));
        assertThat(fields.get(1).signature().base()).isEqualTo("VARCHAR");
        assertThat(observed.encodedRecordSha256()).isEqualTo(Sha256Digests.sha256Hex(record.value()));
    }

    @Test
    void officialJsonDeclarationPreservesItsSourceTextAndOrdinaryBusinessString() throws Exception {
        // Representative distinct, actual pgoutput JSON and JSONB text from PostgreSQL 16.
        // In particular, the JSONB value is not the original statement's input text.
        String json = "{  \"z\" : [1.2300, null], \"中文\" : \"雪\", \"a\" : 2 }";
        String jsonb = "{\"a\": 2, \"z\": [1.2300, null], \"中文\": \"雪\"}";
        Schema logicalJson = SchemaBuilder.string().name("io.debezium.data.Json").optional().build();
        Schema row = SchemaBuilder.struct().optional().field("json", logicalJson).field("jsonb", logicalJson)
                .field("text", Schema.STRING_SCHEMA).build();
        var record = record(encode(row, new Struct(row).put("json", json).put("jsonb", jsonb).put("text", json),
                new Struct(row).put("json", "null").put("jsonb", null).put("text", "null")));
        // The official Kafka Connect JsonConverter emits this complete outer envelope.
        // The inner strings are the downstream byte-fidelity oracle, not the original INSERT literal.
        var emitted = org.pangrova.common.json.CanonicalJsonMapper.readTree(
                new String(record.value(), java.nio.charset.StandardCharsets.UTF_8)).path("payload");
        var before = emitted.path("before");
        var after = emitted.path("after");
        assertThat(before.path("json").textValue()).isEqualTo(json);
        assertThat(before.path("jsonb").textValue()).isEqualTo(jsonb);
        assertThat(before.path("text").textValue()).isEqualTo(json);
        assertThat(after.path("json").textValue()).isEqualTo("null");
        assertThat(after.path("jsonb").isNull()).isTrue();
        assertThat(after.path("text").textValue()).isEqualTo("null");

        var converter = new DebeziumJsonConverter();
        var decoded = converter.decode(record).envelopes().get(0);
        assertThat(decoded.before().get("json")).isEqualTo(before.path("json").textValue());
        assertThat(decoded.before().get("jsonb")).isEqualTo(before.path("jsonb").textValue());
        assertThat(decoded.before().get("text")).isEqualTo(before.path("text").textValue());
        assertThat(decoded.after().get("json")).isEqualTo(after.path("json").textValue());
        assertThat(decoded.after().containsColumn("jsonb")).isTrue();
        assertThat(decoded.after().get("jsonb")).isNull();
        assertThat(decoded.after().get("text")).isEqualTo(after.path("text").textValue());
        var observed = converter.observeImageSchema(record).orElseThrow().requireRecord(record, 1);
        assertThat(observed.envelopes().get(0).before()).isEqualTo(observed.envelopes().get(0).after());
        var fields = observed.envelopes().get(0).after().children();
        var exactJson = new DeclaredType(new TypeSignature("JSON"), true, List.of());
        assertThat(fields.subList(0, 2)).containsExactly(exactJson, exactJson);
        assertThat(fields.get(2).signature().base()).isEqualTo("VARCHAR");
        assertThat(observed.encodedRecordSha256()).isEqualTo(Sha256Digests.sha256Hex(record.value()));
    }

    @Test
    void ordinarySchemaLessAndVariablePrecisionRecordsRemainOrdinaryWithoutImageQualification() {
        var converter = new DebeziumJsonConverter();
        var ordinary = record("""
                {"before":null,"after":{"id":1,"amount":null},"source":{"db":"raw","table":"events"},"op":"c"}
                """.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        assertThat(converter.decode(ordinary).envelopes()).hasSize(1);
        assertThat(converter.observeImageSchema(ordinary)).isEmpty();
        var variable = record(DebeziumConnectDecimalTest.publicationMessage());
        assertThat(converter.decode(variable).envelopes()).hasSize(1);
        assertThat(converter.observeImageSchema(variable)).isEmpty();

        Schema decimal = Decimal.builder(2).optional().build();
        Schema row = SchemaBuilder.struct().optional().field("amount", decimal).build();
        var precisionless = record(encode(row, null, new Struct(row).put("amount", new BigDecimal("1.20"))));
        assertThat(converter.decode(precisionless).envelopes()).hasSize(1);
        assertThat(converter.observeImageSchema(precisionless)).isEmpty();
    }

    private static TypeSignature time(int precision) {
        return new TypeSignature("TIME", List.of(TypeSignature.TypeParameter.ofLong(precision)));
    }

    private static SourceRecord record(byte[] value) {
        return new SourceRecord("orders", 0, 10, new byte[]{1}, value, 0L);
    }

    private static byte[] encode(Schema row, Struct before, Struct after) {
        Schema source = SchemaBuilder.struct().field("db", Schema.STRING_SCHEMA)
                .field("table", Schema.STRING_SCHEMA).field("ts_ms", Schema.INT64_SCHEMA).build();
        Schema envelope = SchemaBuilder.struct().field("before", row).field("after", row)
                .field("source", source).field("op", Schema.STRING_SCHEMA).build();
        Struct payload = new Struct(envelope).put("before", before).put("after", after)
                .put("source", new Struct(source).put("db", "raw").put("table", "events")
                        .put("ts_ms", 1700000000000L)).put("op", before == null ? "c" : "u");
        try (var converter = new JsonConverter()) {
            converter.configure(Map.of("schemas.enable", true), false);
            return converter.fromConnectData("orders", envelope, payload);
        }
    }
}
