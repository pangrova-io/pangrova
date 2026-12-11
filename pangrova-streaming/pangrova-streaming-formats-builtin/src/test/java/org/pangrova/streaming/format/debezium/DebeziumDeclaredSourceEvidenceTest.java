package org.pangrova.streaming.format.debezium;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence.KeyField;
import org.pangrova.streaming.api.enums.CdcSourceScalarType;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence.TransactionPosition;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.format.canal.CanalJsonConverter;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DebeziumDeclaredSourceEvidenceTest {
    private static final Schema ROW = SchemaBuilder.struct().optional().field("id", Schema.INT64_SCHEMA).build();
    private static final Schema SOURCE = SchemaBuilder.struct().field("db", Schema.STRING_SCHEMA)
            .field("table", Schema.STRING_SCHEMA).field("ts_ms", Schema.INT64_SCHEMA).build();
    private static final Schema TRANSACTION = SchemaBuilder.struct().field("id", Schema.STRING_SCHEMA)
            .field("total_order", Schema.INT64_SCHEMA).field("data_collection_order", Schema.INT64_SCHEMA).build();
    private static final Schema ENVELOPE = SchemaBuilder.struct().field("before", ROW).field("after", ROW)
            .field("source", SOURCE).field("op", Schema.STRING_SCHEMA).field("transaction", TRANSACTION).build();

    @Test
    void declaredConnectWidthsAndWithinTransactionPositionsRemainTypedAndIndependentOfDecode() {
        Schema schema = SchemaBuilder.struct().name("raw.events.Key")
                .field("tiny", Schema.INT8_SCHEMA).field("small", Schema.INT16_SCHEMA)
                .field("integer", Schema.INT32_SCHEMA).field("id", Schema.INT64_SCHEMA)
                .field("enabled", Schema.BOOLEAN_SCHEMA).field("name", Schema.OPTIONAL_STRING_SCHEMA).build();
        Struct key = new Struct(schema).put("tiny", (byte) -12).put("small", (short) 32000)
                .put("integer", 2_147_483_647).put("id", 4_611_686_018_427_387_904L)
                .put("enabled", true).put("name", "中文");
        byte[] encoded = encode(schema, key, true, true);
        var converter = new DebeziumJsonConverter();
        var record = record(encoded, transactionValue());
        var original = converter.decode(record);
        var evidence = converter.observeDeclaredSourceEvidence(record);
        var transportKey = evidence.transportKey().orElseThrow();
        assertThat(converter.observeDeclaredTransportKey(record)).contains(transportKey);
        assertThat(transportKey.schemaName()).contains("raw.events.Key");
        assertThat(transportKey.encodedKeySha256()).isEqualTo(Sha256Digests.sha256Hex(encoded));
        assertThat(transportKey.fields()).containsExactly(
                new KeyField("tiny", CdcSourceScalarType.INT8, false, (byte) -12),
                new KeyField("small", CdcSourceScalarType.INT16, false, (short) 32000),
                new KeyField("integer", CdcSourceScalarType.INT32, false, 2_147_483_647),
                new KeyField("id", CdcSourceScalarType.INT64, false, 4_611_686_018_427_387_904L),
                new KeyField("enabled", CdcSourceScalarType.BOOLEAN, false, true),
                new KeyField("name", CdcSourceScalarType.STRING, true, "中文"));
        var otherEncoded = encode(schema, key.put("id", 3L), true, true);
        var other = converter.observeDeclaredSourceEvidence(record(otherEncoded, transactionValue()))
                .transportKey().orElseThrow();
        assertThat(other.declarationSha256()).isEqualTo(transportKey.declarationSha256());
        assertThat(other.encodedKeySha256()).isNotEqualTo(transportKey.encodedKeySha256());
        assertThat(evidence.transaction()).contains(new TransactionPosition("source-tx-1", 4, 2));
        assertThat(original.envelopes()).singleElement().satisfies(event -> {
            assertThat(event.operation()).isEqualTo(CdcOperation.INSERT);
            assertThat(event.after().get("id")).isEqualTo(1);
        });
        assertThat(converter.decode(record)).isEqualTo(original);
    }

    @Test
    void independentlyEncodedOrUnknownKeysDoNotEraseARealTransactionDeclaration() {
        var converter = new DebeziumJsonConverter();
        var schema = SchemaBuilder.struct().field("id", SchemaBuilder.int64().name("other.logical").build()).build();
        byte[] unknown = encode(schema, new Struct(schema).put("id", 2L), true, true);
        for (byte[] key : new byte[][] {unknown, new byte[] {1, 2, 3},
                "{\"id\":2}".getBytes(StandardCharsets.UTF_8)}) {
            var record = record(key, transactionValue());
            var evidence = converter.observeDeclaredSourceEvidence(record);
            assertThat(evidence.transportKey()).isEmpty();
            assertThat(evidence.transaction()).contains(new TransactionPosition("source-tx-1", 4, 2));
            assertThat(converter.decode(record).envelopes()).hasSize(1);
        }
    }

    @Test
    void knownTransportKeyCanBeObservedWithoutAnyTransactionOrNewControlSemantics() {
        var schema = SchemaBuilder.struct().field("id", Schema.INT64_SCHEMA).build();
        byte[] key = encode(schema, new Struct(schema).put("id", 3L), true, true);
        var converter = new DebeziumJsonConverter();
        var ordinary = record(key, """
                {"before":null,"after":{"id":3},"op":"c","source":{"db":"raw","table":"events","ts_ms":1}}
                """.getBytes(StandardCharsets.UTF_8));
        var evidence = converter.observeDeclaredSourceEvidence(ordinary);
        assertThat(evidence.transportKey().orElseThrow().fields())
                .containsExactly(new KeyField("id", CdcSourceScalarType.INT64, false, 3L));
        assertThat(evidence.transaction()).isEmpty();
        var tombstone = record(key, null);
        assertThat(converter.observeDeclaredSourceEvidence(tombstone)).isEqualTo(evidence);
        assertThat(converter.observeDeclaredTransportKey(ordinary)).isEqualTo(evidence.transportKey());
        assertThat(converter.observeDeclaredTransportKey(tombstone)).isEqualTo(evidence.transportKey());
        assertThat(converter.decode(tombstone).envelopes()).isEmpty();

        // An existing provider has no reason to treat another format's transport declaration as its own.
        var canal = new CanalJsonConverter();
        var canalRecord = record(key, """
                {"type":"INSERT","database":"raw","table":"events","data":[{"id":3}],
                 "pkNames":["id"],"gtid":"instance:1","es":1}
                """.getBytes(StandardCharsets.UTF_8));
        assertThat(canal.observeDeclaredSourceEvidence(canalRecord)).isEqualTo(CdcDeclaredSourceEvidence.empty());
        assertThat(canal.observeDeclaredTransportKey(canalRecord)).isEmpty();
        assertThat(canal.decode(canalRecord).envelopes()).hasSize(1);
    }

    private static byte[] transactionValue() {
        var row = new Struct(ROW).put("id", 1L);
        var source = new Struct(SOURCE).put("db", "raw").put("table", "events").put("ts_ms", 1700000000000L);
        var txn = new Struct(TRANSACTION).put("id", "source-tx-1").put("total_order", 4L)
                .put("data_collection_order", 2L);
        return encode(ENVELOPE, new Struct(ENVELOPE).put("before", null).put("after", row)
                .put("source", source).put("op", "c").put("transaction", txn), false, true);
    }

    private static byte[] encode(Schema schema, Struct value, boolean isKey, boolean schemas) {
        try (var converter = new JsonConverter()) {
            converter.configure(Map.of("schemas.enable", schemas), isKey);
            return converter.fromConnectData("fixture", schema, value);
        }
    }

    private static SourceRecord record(byte[] key, byte[] value) {
        return new SourceRecord("fixture", 1, 4, key, value, 1700000001000L);
    }
}
