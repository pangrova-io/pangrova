package org.pangrova.streaming.cdc;

import org.pangrova.streaming.exception.RealtimeEventBatchTooLargeException;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.cdc.CdcSourceImageSchema;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.source.CdcBufferBudget;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.types.DeclaredType;
import org.pangrova.types.TypeSignature;
import org.pangrova.types.TypeSignature.TypeParameter;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RealtimeEventArrowBatchTest {
    private static final long BYTES = 8L * 1024 * 1024;
    private static final String SCHEMA_SHA = Sha256Digests.sha256Hex("declaration".getBytes(StandardCharsets.UTF_8));
    private static final CdcSourceIncarnation SOURCE = new CdcSourceIncarnation("fixture", "fixture-physical-source");
    private static final TypeSignature AMOUNT = new TypeSignature("DECIMAL", List.of(
            TypeParameter.ofLong(18), TypeParameter.ofLong(2)));
    private static final DeclaredType ROW = new DeclaredType(new TypeSignature("ROW", List.of(
            TypeParameter.ofNamedType("amount", AMOUNT))), true, List.of(new DeclaredType(AMOUNT, false, List.of())));

    @Test
    void actualPositionsCarryExactTypedImagesIntoOneRetryDeterministicArrowFragment() throws IOException {
        var first = position(0, 10, List.of(event(CdcOperation.INSERT, null, "100.01"),
                event(CdcOperation.UPDATE, "100.01", "101.01")));
        var second = position(0, 11, List.of(event(CdcOperation.DELETE, "101.01", null)));
        try (var allocator = new RootAllocator(BYTES)) {
            var encoded = RealtimeEventArrowBatch.encode(first.shardId(), List.of(first, second), allocator,
                    CdcBufferBudget.standard());
            assertThat(RealtimeEventArrowBatch.encode(first.shardId(), List.of(first, second), allocator,
                    CdcBufferBudget.standard())).containsExactly(encoded);
            assertThat(allocator.getAllocatedMemory()).isZero();
            try (var reader = new ArrowStreamReader(new ByteArrayInputStream(encoded), allocator)) {
                assertThat(reader.loadNextBatch()).isTrue();
                var root = reader.getVectorSchemaRoot();
                assertThat(root.getSchema()).isEqualTo(RealtimeEventArrowBatch.schema());
                assertThat(root.getRowCount()).isEqualTo(3);
                var ids = (VarCharVector) root.getVector("event_id");
                assertThat(ids.getObject(0).toString()).isEqualTo(first.eventId(0));
                assertThat(ids.getObject(1).toString()).isEqualTo(first.eventId(1));
                assertThat(ids.getObject(2).toString()).isEqualTo(second.eventId(0));
                var ordinals = (IntVector) root.getVector("decode_ordinal");
                assertThat(ordinals.get(0)).isZero();
                assertThat(ordinals.get(1)).isOne();
                var before = (VarBinaryVector) root.getVector("before_image");
                var after = (VarBinaryVector) root.getVector("after_image");
                assertThat(before.isNull(0)).isTrue();
                assertThat(after.isNull(2)).isTrue();
                verifyImage(after.get(0), "100.01", allocator);
                verifyImage(before.get(1), "100.01", allocator);
                verifyImage(after.get(1), "101.01", allocator);
                verifyImage(before.get(2), "101.01", allocator);
                assertThat(root.getVector("source_schema_sha256").getObject(0).toString()).isEqualTo(SCHEMA_SHA);
                assertThat(root.getVector("source_record_sha256").getObject(2).toString())
                        .isEqualTo(second.imageSchema().orElseThrow().encodedRecordSha256());
                assertThat(reader.loadNextBatch()).isFalse();
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    @Test
    void sourceTimePrecisionsRoundTripInsideTheOriginalEventFragment() throws IOException {
        var milli = new TypeSignature("TIME", List.of(TypeParameter.ofLong(3)));
        var micro = new TypeSignature("TIME", List.of(TypeParameter.ofLong(6)));
        var nano = new TypeSignature("TIME", List.of(TypeParameter.ofLong(9)));
        var row = new DeclaredType(new TypeSignature("ROW", List.of(TypeParameter.ofNamedType("milli", milli),
                TypeParameter.ofNamedType("micro", micro), TypeParameter.ofNamedType("nano", nano))), true,
                List.of(new DeclaredType(milli, false, List.of()), new DeclaredType(micro, false, List.of()),
                        new DeclaredType(nano, false, List.of())));
        long before = 45_296_123_456_789L;
        var event = new CdcEnvelope(CdcOperation.UPDATE, "orders", timeImage(before, 0),
                timeImage(before, 1), Optional.empty(), 0, Map.of());
        var source = new SourceRecord("orders", 0, 10, null, new byte[]{1, 2, 3}, 0);
        var schema = new CdcSourceImageSchema(Sha256Digests.sha256Hex(source.value()), SCHEMA_SHA,
                List.of(new CdcSourceImageSchema.Images(row, row)));
        var position = CdcPositionedRecord.observed(SOURCE, source, List.of(event), Optional.of(schema));
        try (var allocator = new RootAllocator(BYTES)) {
            byte[] encoded = RealtimeEventArrowBatch.encode(position.shardId(), List.of(position), allocator,
                    CdcBufferBudget.standard());
            assertThat(RealtimeEventArrowBatch.encode(position.shardId(), List.of(position), allocator,
                    CdcBufferBudget.standard())).containsExactly(encoded);
            try (var reader = new ArrowStreamReader(new ByteArrayInputStream(encoded), allocator)) {
                assertThat(reader.loadNextBatch()).isTrue();
                var root = reader.getVectorSchemaRoot();
                verifyTime(((VarBinaryVector) root.getVector("before_image")).get(0), before, 0, allocator);
                verifyTime(((VarBinaryVector) root.getVector("after_image")).get(0), before, 1, allocator);
                assertThat(root.getVector("source_record_sha256").getObject(0).toString())
                        .isEqualTo(schema.encodedRecordSha256());
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    private static CdcRow timeImage(long nanos, int step) {
        return CdcRow.of(Map.of("milli", LocalTime.ofNanoOfDay((nanos / 1000000L + step) * 1000000L),
                "micro", LocalTime.ofNanoOfDay((nanos / 1000L + step) * 1000L),
                "nano", LocalTime.ofNanoOfDay(nanos + step)));
    }

    private static void verifyTime(byte[] bytes, long nanos, int step, RootAllocator allocator) throws IOException {
        try (var image = new ArrowStreamReader(new ByteArrayInputStream(bytes), allocator)) {
            assertThat(image.loadNextBatch()).isTrue();
            var root = image.getVectorSchemaRoot();
            assertThat(((TimeMilliVector) root.getVector("milli")).get(0)).isEqualTo((int) (nanos / 1000000L) + step);
            assertThat(((TimeMicroVector) root.getVector("micro")).get(0)).isEqualTo(nanos / 1000L + step);
            assertThat(((TimeNanoVector) root.getVector("nano")).get(0)).isEqualTo(nanos + step);
            assertThat(image.loadNextBatch()).isFalse();
        }
    }

    @Test
    void actualUuidImageRemainsSemanticUuidAndOrdinaryStringRemainsText() throws IOException {
        String before = "00112233-4455-6677-8899-aabbccddeeff";
        String after = "ff112233-4455-6677-8899-aabbccddeeff";
        TypeSignature uuid = new TypeSignature("UUID");
        TypeSignature text = org.pangrova.types.primitive.VarcharType.UNBOUNDED.getTypeSignature();
        var declaration = new DeclaredType(new TypeSignature("ROW", List.of(
                TypeParameter.ofNamedType("id", uuid), TypeParameter.ofNamedType("label", text))), true,
                List.of(new DeclaredType(uuid, true, List.of()), new DeclaredType(text, false, List.of())));
        var event = new CdcEnvelope(CdcOperation.UPDATE, "orders",
                CdcRow.of(Map.of("id", before, "label", before)),
                CdcRow.of(Map.of("id", after, "label", after)), Optional.empty(), 0, Map.of());
        byte[] raw = "uuid-update".getBytes(StandardCharsets.UTF_8);
        var source = new SourceRecord("orders", 0, 12, null, raw, 0);
        var schema = new CdcSourceImageSchema(Sha256Digests.sha256Hex(raw), SCHEMA_SHA,
                List.of(new CdcSourceImageSchema.Images(declaration, declaration)));
        var position = CdcPositionedRecord.observed(SOURCE, source, List.of(event), Optional.of(schema));
        try (var allocator = new RootAllocator(BYTES)) {
            byte[] encoded = RealtimeEventArrowBatch.encode(position.shardId(), List.of(position), allocator,
                    CdcBufferBudget.standard());
            assertThat(RealtimeEventArrowBatch.encode(position.shardId(), List.of(position), allocator,
                    CdcBufferBudget.standard())).containsExactly(encoded);
            try (var outer = new ArrowStreamReader(new ByteArrayInputStream(encoded), allocator)) {
                assertThat(outer.loadNextBatch()).isTrue();
                var fields = outer.getVectorSchemaRoot();
                verifyUuid(((VarBinaryVector) fields.getVector("before_image")).get(0), before, allocator);
                verifyUuid(((VarBinaryVector) fields.getVector("after_image")).get(0), after, allocator);
                assertThat(fields.getVector("source_record_sha256").getObject(0).toString())
                        .isEqualTo(schema.encodedRecordSha256());
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    private static void verifyUuid(byte[] bytes, String expected, RootAllocator allocator) throws IOException {
        try (var image = new ArrowStreamReader(new ByteArrayInputStream(bytes), allocator)) {
            assertThat(image.loadNextBatch()).isTrue();
            var root = image.getVectorSchemaRoot();
            var id = root.getVector("id");
            assertThat(id.getField().getMetadata()).containsEntry("ARROW:extension:name", "arrow.uuid");
            java.util.UUID uuid = java.util.UUID.fromString(expected);
            Object actual = id.getObject(0);
            if (actual instanceof byte[] binary) {
                assertThat(binary).containsExactly(org.apache.arrow.vector.util.UuidUtility.getBytesFromUUID(uuid));
            } else {
                assertThat(actual).isEqualTo(uuid);
            }
            assertThat(root.getVector("label").getObject(0).toString()).isEqualTo(expected);
            assertThat(image.loadNextBatch()).isFalse();
        }
    }

    @Test
    void fragmentIsBoundedAndRetainsTheOriginalPartitionOwnership() {
        var first = position(0, 10, List.of(event(CdcOperation.INSERT, null, "100.01")));
        var second = position(1, 10, first.envelopes());
        try (var allocator = new RootAllocator(BYTES)) {
            assertThatThrownBy(() -> RealtimeEventArrowBatch.encode(first.shardId(), List.of(first, second), allocator,
                    CdcBufferBudget.standard())).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("partition");
            assertThatThrownBy(() -> RealtimeEventArrowBatch.encode(first.shardId(), List.of(first), allocator,
                    new CdcBufferBudget(100, 100))).isInstanceOf(RealtimeEventBatchTooLargeException.class);
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    private static void verifyImage(byte[] bytes, String amount, RootAllocator allocator) throws IOException {
        try (var image = new ArrowStreamReader(new ByteArrayInputStream(bytes), allocator)) {
            assertThat(image.loadNextBatch()).isTrue();
            var root = image.getVectorSchemaRoot();
            assertThat(root.getRowCount()).isOne();
            assertThat(root.getVector("amount").getObject(0)).isEqualTo(new BigDecimal(amount));
            assertThat(image.loadNextBatch()).isFalse();
        }
    }

    private static CdcPositionedRecord position(int partition, long offset, List<CdcEnvelope> events) {
        byte[] raw = Long.toString(offset).getBytes(StandardCharsets.UTF_8);
        var record = new SourceRecord("orders", partition, offset, null, raw, 0);
        var schema = new CdcSourceImageSchema(Sha256Digests.sha256Hex(raw), SCHEMA_SHA,
                events.stream().map(ignored -> new CdcSourceImageSchema.Images(ROW, ROW)).toList());
        return CdcPositionedRecord.observed(SOURCE, record, events, Optional.of(schema));
    }

    private static CdcEnvelope event(CdcOperation operation, String before, String after) {
        return new CdcEnvelope(operation, "orders", image(before), image(after), Optional.empty(), 0, Map.of());
    }

    private static CdcRow image(String value) {
        return value == null ? null : CdcRow.of(Map.of("amount", new BigDecimal(value)));
    }
}
