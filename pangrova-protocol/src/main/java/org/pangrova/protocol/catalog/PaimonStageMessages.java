package org.pangrova.protocol.catalog;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Arrays;
import java.util.Objects;
import org.pangrova.protocol.catalog.enums.PaimonStageOperation;

/** Explicit JSON control envelope with bounded wire bytes. No class name or polymorphic deserialization on the wire. */
@Internal
public final class PaimonStageMessages {
    private static final ObjectMapper MAPPER = JsonMapperFactory.create()
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);

    private PaimonStageMessages() {}

    public record Call(PaimonStageExchange.Ref ref, PaimonStageOperation operation, JsonNode value) {
        public Call {
            Objects.requireNonNull(ref);
            Objects.requireNonNull(operation);
            Objects.requireNonNull(value);
        }
    }

    public static JsonNode value(Object data) { return MAPPER.valueToTree(data); }

    public static <T> T read(JsonNode value, Class<T> type) throws IOException {
        return Objects.requireNonNull(MAPPER.treeToValue(value, type), "Missing stage operation data");
    }

    public static <T> T read(InputStream input, int limit, Class<T> type) throws IOException {
        byte[] bytes = input.readNBytes(limit + 1);
        if (bytes.length == 0 || bytes.length > limit) throw new IOException("Stage message exceeds its bound");
        return MAPPER.readValue(bytes, type);
    }

    /** Encodes under the wire budget, not into an unbounded intermediate JSON tree or byte array. */
    public static Frame encode(Object value, int limit) throws IOException {
        var buffer = new FrameBuffer(limit);
        MAPPER.writeValue(buffer, value);
        return buffer.finish();
    }

    public static byte[] write(Object data, int limit) throws IOException {
        var frame = encode(data, limit);
        return Arrays.copyOf(frame.bytes, frame.size);
    }

    /** Immutable, single-owner transfer from the encoder or HTTP body subscriber. */
    public static final class Frame {
        private final byte[] bytes;
        private final int size;

        private Frame(byte[] bytes, int size) {
            this.bytes = bytes;
            this.size = size;
        }

        public int size() { return size; }

        public void writeTo(OutputStream output) throws IOException { output.write(bytes, 0, size); }

        public <T> T read(Class<T> type) throws IOException {
            return MAPPER.readValue(bytes, 0, size, type);
        }
    }

    /** Collect serialized or received bytes with a hard cap on both length and backing capacity. */
    public static final class FrameBuffer extends OutputStream {
        private final int limit;
        private byte[] bytes;
        private int size;

        public FrameBuffer(int limit) {
            if (limit <= 0) throw new IllegalArgumentException("Stage frame requires a positive limit");
            this.limit = limit;
            this.bytes = new byte[Math.min(limit, 256)];
        }

        @Override public void write(int value) throws IOException {
            grow(1);
            bytes[size++] = (byte) value;
        }

        @Override public void write(byte[] input, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, input.length);
            grow(length);
            System.arraycopy(input, offset, bytes, size, length);
            size += length;
        }

        private void grow(int length) throws IOException {
            if (bytes == null) throw new IOException("Stage frame is already finished");
            if (length > limit - size) throw new IOException("Stage message exceeds its bound");
            int needed = size + length;
            if (needed > bytes.length) {
                int grown = bytes.length + Math.min(bytes.length, limit - bytes.length);
                bytes = Arrays.copyOf(bytes, Math.max(needed, grown));
            }
        }

        /** Transfer this body to its reader without copying the received bytes. */
        public Frame finish() throws IOException {
            if (bytes == null || size == 0) throw new IOException("Missing stage frame");
            var frame = new Frame(bytes, size);
            bytes = null;
            return frame;
        }
    }
}
