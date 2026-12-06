package org.pangrova.indexing.codec.data;

import org.pangrova.indexing.api.constants.ScalarIndexArtifactFormat;
import org.pangrova.indexing.api.codec.TypeSerializer;

import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.data.IndexData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Optional;
import java.util.zip.CRC32;

/**
 * Serializes and deserializes {@link IndexData} with a common binary header.
 *
 * <p>Wire format:</p>
 * <pre>
 * [magic: 4B] [version: 2B] [typeStableId: 2B] [reserved: 4B] [payloadLen: 4B] [payload: N B] [crc32: 4B]
 * </pre>
 *
 * <p>Delegates type-specific serialization to {@link TypeSerializer} implementations.</p>
 */
public final class IndexSerializer {

    private static final Logger LOG = LoggerFactory.getLogger(IndexSerializer.class);

    static final int MAGIC = 0x41455448; // "AETH"
    static final short CURRENT_FORMAT_VERSION = ScalarIndexArtifactFormat.MAJOR;
    static final int HEADER_SIZE = 16; // 4 + 2 + 2 + 4 + 4
    static final int CRC_SIZE = 4;

    private final TypeSerializerRegistry registry;
    private final boolean checksumEnabled;

    /** Backward-compatible constructor — checksum enabled by default. */
    public IndexSerializer(TypeSerializerRegistry registry) {
        this(registry, true);
    }

    /**
     * Creates a serializer with explicit checksum control.
     *
     * @param registry        type serializer registry
     * @param checksumEnabled whether CRC32 checksum is written and verified
     */
    public IndexSerializer(TypeSerializerRegistry registry, boolean checksumEnabled) {
        this.registry = registry;
        this.checksumEnabled = checksumEnabled;
    }

    /**
     * Serializes index data to bytes with header and CRC32 trailer.
     *
     * @param data the index data to serialize
     * @return serialized bytes
     */
    public byte[] serialize(IndexData data) {
        return prepare(data).toBytes();
    }

    /**
     * Prepares the versioned artifact before storage ownership is acquired.
     * The type codec still produces one payload array, but the envelope does
     * not require a second full-size array on the production write path.
     */
    public PreparedArtifact prepare(IndexData data) {
        TypeSerializer<?> serializer = registry.get(data.indexType());
        byte[] payload = serializePayload(serializer, data);
        ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE).order(ByteOrder.BIG_ENDIAN);
        header.putInt(MAGIC);
        header.putShort(CURRENT_FORMAT_VERSION);
        header.putShort((short) data.indexType().getStableId());
        header.putInt(0); // reserved
        header.putInt(payload.length);

        byte[] trailer = new byte[0];
        if (checksumEnabled) {
            CRC32 crc = new CRC32();
            crc.update(header.array());
            crc.update(payload);
            trailer = ByteBuffer.allocate(CRC_SIZE).order(ByteOrder.BIG_ENDIAN)
                    .putInt((int) crc.getValue()).array();
        }
        return new PreparedArtifact(header.array(), payload, trailer);
    }

    /** Codec-owned artifact segments; the caller owns the destination stream. */
    public static final class PreparedArtifact {
        private static final int WRITE_CHUNK_BYTES = 64 * 1024;

        private final byte[] header;
        private final byte[] payload;
        private final byte[] trailer;

        private PreparedArtifact(byte[] header, byte[] payload, byte[] trailer) {
            this.header = header;
            this.payload = payload;
            this.trailer = trailer;
        }

        public long sizeBytes() {
            return (long) header.length + payload.length + trailer.length;
        }

        /** Writes the prepared wire-format envelope without closing the caller-owned stream. */
        public void writeTo(OutputStream out) throws IOException {
            out.write(header);
            int offset = 0;
            while (offset < payload.length) {
                int length = Math.min(WRITE_CHUNK_BYTES, payload.length - offset);
                out.write(payload, offset, length);
                offset += length;
            }
            if (trailer.length != 0) {
                out.write(trailer);
            }
        }

        private byte[] toBytes() {
            ByteBuffer buffer = ByteBuffer.allocate(Math.toIntExact(sizeBytes()));
            return buffer.put(header).put(payload).put(trailer).array();
        }
    }

    /**
     * Deserializes index data from bytes, validating header and CRC32.
     *
     * <p>Returns {@link Optional#empty()} with a WARN log if the format version
     * is newer than {@link #CURRENT_FORMAT_VERSION} (forward-compatible skip).</p>
     *
     * @param bytes the serialized bytes
     * @return the deserialized index data, or empty if version is unsupported
     * @throws IllegalArgumentException if the data is malformed
     */
    public Optional<IndexData> deserialize(byte[] bytes) {
        validateMinLength(bytes, checksumEnabled);
        ByteBuffer buf = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        validateMagic(buf);
        short version = buf.getShort();
        if (version > CURRENT_FORMAT_VERSION) {
            LOG.warn("action=skip_future_version version={} current={}",
                    version, CURRENT_FORMAT_VERSION);
            return Optional.empty();
        }
        IndexType indexType = readIndexType(buf);
        byte[] payload = readPayload(buf, bytes, checksumEnabled);
        return Optional.of(deserializeByVersion(version, indexType, payload));
    }

    private static void validateMinLength(byte[] bytes, boolean checksumEnabled) {
        int minLength = checksumEnabled ? HEADER_SIZE + CRC_SIZE : HEADER_SIZE;
        if (bytes.length < minLength) {
            throw new IllegalArgumentException(
                    "Data too short: expected at least " + minLength
                            + " bytes, got " + bytes.length);
        }
    }

    private static void validateMagic(ByteBuffer buf) {
        int magic = buf.getInt();
        if (magic != MAGIC) {
            throw new IllegalArgumentException(
                    "Invalid magic bytes: expected 0x" + Integer.toHexString(MAGIC)
                            + ", got 0x" + Integer.toHexString(magic));
        }
    }

    private static IndexType readIndexType(ByteBuffer buf) {
        short stableId = buf.getShort();
        return IndexType.fromStableId(stableId);
    }

    private static byte[] readPayload(ByteBuffer buf, byte[] bytes, boolean checksumEnabled) {
        buf.getInt(); // skip reserved
        int payloadLen = buf.getInt();
        int expectedLength = checksumEnabled
                ? HEADER_SIZE + payloadLen + CRC_SIZE
                : HEADER_SIZE + payloadLen;
        if (bytes.length != expectedLength) {
            throw new IllegalArgumentException(
                    "Payload length mismatch: header says " + payloadLen
                            + " but total bytes = " + bytes.length);
        }
        byte[] payload = new byte[payloadLen];
        buf.get(payload);
        if (checksumEnabled) {
            validateCrc(buf, bytes, payloadLen);
        }
        return payload;
    }

    private static void validateCrc(ByteBuffer buf, byte[] bytes, int payloadLen) {
        int storedCrc = buf.getInt();
        CRC32 crc = new CRC32();
        // Recompute over the on-wire header + payload (every byte that the
        // serializer fed into CRC32). Skipping the header would let a corrupt
        // magic/version/typeId slip through.
        crc.update(bytes, 0, HEADER_SIZE + payloadLen);
        int computedCrc = (int) crc.getValue();
        if (storedCrc != computedCrc) {
            throw new IllegalArgumentException(
                    "CRC32 mismatch: stored=0x" + Integer.toHexString(storedCrc)
                            + ", computed=0x" + Integer.toHexString(computedCrc));
        }
    }

    private IndexData deserializeByVersion(short version, IndexType indexType, byte[] payload) {
        // Version-specific deserialization dispatch
        return switch (version) {
            case 1 -> registry.get(indexType).deserialize(payload);
            default -> throw new IllegalArgumentException(
                    "Unsupported format version for deserialization: " + version);
        };
    }

    @SuppressWarnings("unchecked")
    private static <T extends IndexData> byte[] serializePayload(
            TypeSerializer<T> serializer, IndexData data) {
        return serializer.serialize((T) data);
    }
}
