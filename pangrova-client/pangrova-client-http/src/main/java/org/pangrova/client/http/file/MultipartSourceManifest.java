package org.pangrova.client.http.file;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Local SHA-256 commitment over the complete source and each exact sequential part. */
public record MultipartSourceManifest(long totalBytes, long partSize, String sha256, List<String> partSha256) {
    private static final int VERSION = 1;
    private static final Set<String> FIELDS = Set.of("version", "totalBytes", "partSize", "sha256", "partSha256");

    public MultipartSourceManifest {
        int count = MultipartLimits.partCount(totalBytes, partSize);
        partSha256 = List.copyOf(partSha256);
        if (!Sha256Digests.isSha256Hex(sha256) || partSha256.size() != count
                || !partSha256.stream().allMatch(Sha256Digests::isSha256Hex)) {
            throw new IllegalArgumentException("Invalid multipart source manifest");
        }
    }

    Map<String, Object> payload() {
        return Map.of("version", VERSION, "totalBytes", totalBytes, "partSize", partSize,
                "sha256", sha256, "partSha256", partSha256);
    }

    static MultipartSourceManifest fromPayload(JsonNode value) {
        FileReceiptJson.requireFields(value, FIELDS);
        if (FileReceiptJson.integer(value, "version") != VERSION) throw FileReceiptJson.invalid();
        JsonNode digests = value.get("partSha256");
        if (!digests.isArray() || digests.size() > MultipartLimits.MAX_PARTS) throw FileReceiptJson.invalid();
        var parts = new ArrayList<String>(digests.size());
        for (JsonNode digest : digests) {
            if (!digest.isTextual()) throw FileReceiptJson.invalid();
            parts.add(digest.textValue());
        }
        return new MultipartSourceManifest(FileReceiptJson.integer(value, "totalBytes"),
                FileReceiptJson.integer(value, "partSize"), FileReceiptJson.text(value, "sha256"), parts);
    }
}
