package org.pangrova.streaming.cdc;

import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcSourceImageSchema;
import org.pangrova.streaming.api.source.SourceRecord;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * One complete decoded data record from an admitted source interval. The envelope
 * index is its decode ordinal; record positions come from the source reader, not
 * the converter's payload. Source incarnation is the range's bounded observation,
 * not an additional per-record or publication authorization.
 */
record CdcPositionedRecord(CdcSourceIncarnation source, String topic, int partition,
        long offset, List<CdcEnvelope> envelopes, Optional<CdcSourceImageSchema> imageSchema) {

    private static final int UUID_VERSION_BITS = 0x0f;
    private static final int UUID_VARIANT_BITS = 0x3f;
    private static final int UUID_V8_AND_RFC_VARIANT = 0x80;

    CdcPositionedRecord {
        Objects.requireNonNull(source, "source");
        if (topic == null || topic.isBlank() || partition < 0 || offset < 0) {
            throw new IllegalArgumentException("CDC positioned record requires a source position");
        }
        envelopes = List.copyOf(envelopes);
        Objects.requireNonNull(imageSchema, "source image schema observation");
        if (envelopes.isEmpty()) {
            throw new IllegalArgumentException("CDC positioned record requires decoded data changes");
        }
    }

    /** Stable logical identity of one decoded row, independent of its current attempt or schema revision. */
    String eventId(int ordinal) {
        Objects.checkIndex(ordinal, envelopes.size());
        var digest = partitionDigest("pangrova.realtime-event.v1");
        digest.update(ByteBuffer.allocate(Long.BYTES + Integer.BYTES)
                .putLong(offset).putInt(ordinal).array());
        return HexFormat.of().formatHex(digest.digest());
    }

    /** One deterministic, opaque UUIDv8 per observed source partition, shared by retries. */
    UUID shardId() {
        byte[] bytes = partitionDigest("pangrova.realtime-shard.v1").digest();
        bytes[6] = (byte) ((bytes[6] & UUID_VERSION_BITS) | UUID_V8_AND_RFC_VARIANT);
        bytes[8] = (byte) ((bytes[8] & UUID_VARIANT_BITS) | UUID_V8_AND_RFC_VARIANT);
        ByteBuffer uuid = ByteBuffer.wrap(bytes);
        return new UUID(uuid.getLong(), uuid.getLong());
    }

    private MessageDigest partitionDigest(String domain) {
        var digest = Sha256Digests.sha256();
        digest.update(domain.getBytes(StandardCharsets.US_ASCII));
        writeText(digest, source.provider());
        writeText(digest, source.incarnation());
        writeText(digest, topic);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(partition).array());
        return digest;
    }

    private static void writeText(MessageDigest digest, String value) {
        byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(utf8.length).array());
        digest.update(utf8);
    }

    static CdcPositionedRecord observed(CdcSourceIncarnation source, SourceRecord record,
            List<CdcEnvelope> envelopes, Optional<CdcSourceImageSchema> imageSchema) {
        imageSchema.ifPresent(schema -> schema.requireRecord(record, envelopes.size()));
        return new CdcPositionedRecord(source, record.topic(), record.partition(), record.offset(), envelopes,
                imageSchema);
    }
}
