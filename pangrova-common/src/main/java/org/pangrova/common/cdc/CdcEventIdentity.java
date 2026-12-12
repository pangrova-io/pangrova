package org.pangrova.common.cdc;

import org.pangrova.common.crypto.Sha256Digests;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

/** Canonical version-one source positions shared by event encoding and immutable fragment custody. */
public final class CdcEventIdentity {
    private static final int UUID_VERSION_BITS = 0x0f;
    private static final int UUID_VARIANT_BITS = 0x3f;
    private static final int UUID_V8_AND_RFC_VARIANT = 0x80;

    private CdcEventIdentity() {}

    /** Logical identity of one decoded event, independent of attempt and schema revision. */
    public static String eventId(CdcSourceIncarnation source, String topic, int partition,
            long offset, int ordinal) {
        if (offset < 0 || ordinal < 0) {
            throw new IllegalArgumentException("CDC event requires its decoded source position");
        }
        var digest = partitionDigest("pangrova.realtime-event.v1", source, topic, partition);
        digest.update(ByteBuffer.allocate(Long.BYTES + Integer.BYTES)
                .putLong(offset).putInt(ordinal).array());
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Stable RFC 9562 UUIDv8 identity of one observed source partition. */
    public static UUID shardId(CdcSourceIncarnation source, String topic, int partition) {
        byte[] bytes = partitionDigest("pangrova.realtime-shard.v1", source, topic, partition).digest();
        bytes[6] = (byte) ((bytes[6] & UUID_VERSION_BITS) | UUID_V8_AND_RFC_VARIANT);
        bytes[8] = (byte) ((bytes[8] & UUID_VARIANT_BITS) | UUID_V8_AND_RFC_VARIANT);
        ByteBuffer uuid = ByteBuffer.wrap(bytes);
        return new UUID(uuid.getLong(), uuid.getLong());
    }

    private static MessageDigest partitionDigest(String domain, CdcSourceIncarnation source, String topic,
            int partition) {
        Objects.requireNonNull(source, "source");
        if (topic == null || topic.isBlank() || partition < 0) {
            throw new IllegalArgumentException("CDC event requires its observed source partition");
        }
        var digest = Sha256Digests.sha256();
        digest.update(domain.getBytes(StandardCharsets.US_ASCII));
        Sha256Digests.updateUtf8Frame(digest, source.provider());
        Sha256Digests.updateUtf8Frame(digest, source.incarnation());
        Sha256Digests.updateUtf8Frame(digest, topic);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(partition).array());
        return digest;
    }
}
