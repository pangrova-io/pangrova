package org.pangrova.protocol.catalog;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;

/** Explicit JSON control envelope with bounded wire bytes. No class name or polymorphic deserialization on the wire. */
@Internal
public final class PaimonStageMessages {
    private static final ObjectMapper MAPPER = JsonMapperFactory.create()
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);

    private PaimonStageMessages() {}

    public record Call(PaimonStageExchange.Ref ref, PaimonStageExchange.Operation operation, JsonNode value) {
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

    public static byte[] write(Object data, int limit) throws IOException {
        byte[] bytes = MAPPER.writeValueAsBytes(data);
        if (bytes.length > limit) throw new IOException("Stage message exceeds its bound");
        return bytes;
    }
}
