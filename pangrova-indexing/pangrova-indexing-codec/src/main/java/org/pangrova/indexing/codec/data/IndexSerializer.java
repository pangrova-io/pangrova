package org.pangrova.indexing.codec.data;

import org.pangrova.indexing.api.constants.ScalarIndexArtifactFormat;
import org.pangrova.indexing.api.codec.PreparedIndexPayload;
import org.pangrova.indexing.api.codec.TypeSerializer;

import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.data.IndexData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;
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
     * Codecs can retain an immutable wire-length-known source rather than a full payload array.
     */
    public PreparedArtifact prepare(IndexData data) {
        TypeSerializer<?> serializer = registry.get(data.indexType());
        var payload = preparePayload(serializer, data);
        ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE).order(ByteOrder.BIG_ENDIAN);
        header.putInt(MAGIC);
        header.putShort(CURRENT_FORMAT_VERSION);
        header.putShort((short) data.indexType().getStableId());
        header.putInt(0); // reserved
        header.putInt(payload.sizeBytes());
        return new PreparedArtifact(header.array(), payload, checksumEnabled);
    }

    /** Codec-owned artifact; the caller owns the destination stream. */
    public static final class PreparedArtifact {
        private static final int WRITE_CHUNK_BYTES = 64 * 1024;

        private final byte[] header;
        private final PreparedIndexPayload payload;
        private final boolean checksumEnabled;

        private PreparedArtifact(byte[] header, PreparedIndexPayload payload, boolean checksumEnabled) {
            this.header = header;
            this.payload = payload;
            this.checksumEnabled = checksumEnabled;
        }

        public long sizeBytes() {
            return (long) header.length + payload.sizeBytes() + (checksumEnabled ? CRC_SIZE : 0);
        }

        /** Writes exactly the prepared wire-format envelope without closing the caller-owned stream. */
        public void writeTo(OutputStream out) throws IOException {
            out.write(header);
            CRC32 crc = checksumEnabled ? new CRC32() : null;
            if (crc != null) {
                crc.update(header);
            }
            var payloadOutput = new SizedPayloadOutput(out, payload.sizeBytes(), crc);
            payload.writeTo(payloadOutput);
            payloadOutput.requireComplete();
            if (crc != null) {
                out.write(ByteBuffer.allocate(CRC_SIZE).order(ByteOrder.BIG_ENDIAN)
                        .putInt((int) crc.getValue()).array());
            }
        }

        private byte[] toBytes() {
            var buffer = ByteBuffer.allocate(Math.toIntExact(sizeBytes()));
            try {
                writeTo(new OutputStream() {
                    @Override
                    public void write(int value) {
                        buffer.put((byte) value);
                    }

                    @Override
                    public void write(byte[] bytes, int offset, int length) {
                        buffer.put(bytes, offset, length);
                    }
                });
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            return buffer.array();
        }

        /** Bound every delegated write and reject incomplete encodings before a receipt can be returned. */
        private static final class SizedPayloadOutput extends OutputStream {
            private final OutputStream destination;
            private final CRC32 crc;
            private int remaining;

            private SizedPayloadOutput(OutputStream destination, int size, CRC32 crc) {
                this.destination = destination;
                this.remaining = size;
                this.crc = crc;
            }

            @Override
            public void write(int value) throws IOException {
                requireCapacity(1);
                destination.write(value);
                if (crc != null) {
                    crc.update(value);
                }
                remaining--;
            }

            @Override
            public void write(byte[] bytes, int offset, int length) throws IOException {
                Objects.checkFromIndexSize(offset, length, bytes.length);
                requireCapacity(length);
                int end = offset + length;
                while (offset < end) {
                    int count = Math.min(WRITE_CHUNK_BYTES, end - offset);
                    destination.write(bytes, offset, count);
                    if (crc != null) {
                        crc.update(bytes, offset, count);
                    }
                    remaining -= count;
                    offset += count;
                }
            }

            private void requireCapacity(int length) throws IOException {
                if (length > remaining) {
                    throw new IOException("Codec exceeded its prepared payload length");
                }
            }

            private void requireComplete() throws IOException {
                if (remaining != 0) {
                    throw new IOException("Codec did not complete its prepared payload length");
                }
            }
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
    private static <T extends IndexData> PreparedIndexPayload preparePayload(
            TypeSerializer<T> serializer, IndexData data) {
        return serializer.prepare((T) data);
    }
}
