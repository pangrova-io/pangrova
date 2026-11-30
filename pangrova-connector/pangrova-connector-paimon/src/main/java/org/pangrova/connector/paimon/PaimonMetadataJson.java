package org.pangrova.connector.paimon;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonToken;
import org.apache.paimon.utils.JsonSerdeUtil;

import java.io.IOException;

/** Structural limits apply before either catalog requests or retained schema bytes are materialized as SDK objects. */
final class PaimonMetadataJson {
    private static final int MAX_DEPTH = 32;
    private static final int MAX_TOKENS = 131072;
    private static final int MAX_SCALAR = 32768;

    private PaimonMetadataJson() {}

    static void requireObject(byte[] raw) throws IOException {
        try (var parser = JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.getFactory().createParser(raw)) {
            parser.enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw new IOException("Expected a Paimon metadata object");
            }
            checkTokens(parser);
        }
    }

    private static void checkTokens(JsonParser parser) throws IOException {
        int depth = 1;
        int count = 1;
        JsonToken token;
        while ((token = parser.nextToken()) != null) {
            if (depth == 0) throw new IOException("Trailing Paimon metadata values");
            if (token.isStructStart()) depth++;
            if (token.isStructEnd()) depth--;
            boolean oversized = (token.isNumeric() && parser.getTextLength() > 32)
                    || ((token == JsonToken.FIELD_NAME || token == JsonToken.VALUE_STRING)
                            && parser.getTextLength() > MAX_SCALAR);
            if (++count > MAX_TOKENS || depth > MAX_DEPTH || oversized) {
                throw new IllegalArgumentException("Paimon metadata exceeds its structural budget");
            }
        }
    }
}
