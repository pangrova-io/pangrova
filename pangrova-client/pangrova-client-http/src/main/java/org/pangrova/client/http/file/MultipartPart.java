package org.pangrova.client.http.file;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.Map;
import java.util.Set;

/** Exact provider acknowledgement and independently verified local source part digest. */
public record MultipartPart(int number, String etag, long size, String sourceSha256) {
    private static final Set<String> FIELDS = Set.of("partNumber", "etag", "size", "sourceSha256");

    public MultipartPart {
        if (number < 1 || number > MultipartLimits.MAX_PARTS || size < 1 || size > MultipartLimits.MAX_PART_BYTES
                || !MultipartLimits.boundedText(etag, MultipartLimits.MAX_ETAG_BYTES)
                || !Sha256Digests.isSha256Hex(sourceSha256)) {
            throw new IllegalArgumentException("Invalid multipart part");
        }
    }

    public Map<String, Object> wire() {
        return Map.of("partNumber", number, "etag", etag, "size", size);
    }

    Map<String, Object> payload() {
        return Map.of("partNumber", number, "etag", etag, "size", size, "sourceSha256", sourceSha256);
    }

    static MultipartPart fromPayload(JsonNode value) {
        FileReceiptJson.requireFields(value, FIELDS);
        return new MultipartPart(Math.toIntExact(FileReceiptJson.integer(value, "partNumber")),
                FileReceiptJson.text(value, "etag"), FileReceiptJson.integer(value, "size"),
                FileReceiptJson.text(value, "sourceSha256"));
    }
}
