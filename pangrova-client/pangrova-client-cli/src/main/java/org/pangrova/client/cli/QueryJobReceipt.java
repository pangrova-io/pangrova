package org.pangrova.client.cli;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.client.query.SqlSessionIdempotencyKeys;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.UUID;

/** Private persisted submission evidence. Never render receipt content or its signed route/result tickets. */
final class QueryJobReceipt {
    static final int MAX_BYTES = 1024 * 1024;
    private static final int RECEIPT_VERSION = 1;
    private static final String UNKNOWN = "SUBMISSION_UNCONFIRMED";
    private static final String ACCEPTED = "ACCEPTED";

    private QueryJobReceipt() {}

    static String intent(String key, String sqlSha256) throws IOException {
        return encode(UNKNOWN, key, sqlSha256, null);
    }

    static String accepted(String key, String sqlSha256, SubmitQueryResponse response) throws IOException {
        requireOwner(response);
        return encode(ACCEPTED, key, sqlSha256, response);
    }

    private static String encode(String phase, String key, String sqlSha256, SubmitQueryResponse response)
            throws IOException {
        requireIntent(key, sqlSha256);
        var fields = new LinkedHashMap<String, Object>();
        fields.put("receipt_version", RECEIPT_VERSION);
        fields.put("phase", phase);
        fields.put("idempotency_key", key);
        fields.put("sql_sha256", sqlSha256);
        fields.put("submission", response);
        String json;
        try {
            json = JsonMapperFactory.writer().writeValueAsString(fields);
        } catch (IOException failure) {
            throw new IOException("Could not encode private query job receipt");
        }
        if (json.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES) throw invalid();
        return json;
    }

    static SubmitQueryResponse readAccepted(String json) {
        try {
            if (json == null || json.length() > MAX_BYTES || json.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES) {
                throw invalid();
            }
            var mapper = JsonMapperFactory.create().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
            JsonNode root = mapper.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(json);
            if (root == null || !root.isObject() || root.size() != 5
                    || !root.path("receipt_version").isInt()
                    || root.path("receipt_version").intValue() != RECEIPT_VERSION || !root.has("submission")) {
                throw invalid();
            }
            requireIntent(root.path("idempotency_key").textValue(), root.path("sql_sha256").textValue());
            if (UNKNOWN.equals(root.path("phase").textValue()) && root.get("submission").isNull()) {
                throw new IllegalStateException(
                        "Query submission outcome is unconfirmed; never resubmit automatically");
            }
            if (!ACCEPTED.equals(root.path("phase").textValue())) throw invalid();
            var wire = root.get("submission");
            SubmitQueryResponse response = mapper.readerFor(SubmitQueryResponse.class)
                    .with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).readValue(wire);
            requireOwner(response);
            if (!wire.equals(mapper.valueToTree(response))) throw invalid();
            return response;
        } catch (IOException | IllegalArgumentException malformed) {
            throw invalid();
        }
    }

    private static void requireIntent(String key, String sqlSha256) {
        SqlSessionIdempotencyKeys.requireValid(key);
        if (!Sha256Digests.isSha256Hex(sqlSha256)) throw invalid();
    }

    private static void requireOwner(SubmitQueryResponse response) {
        if (response == null || response.ownerEndpoint() == null
                || !UUID.fromString(response.queryId()).toString().equals(response.queryId())) {
            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid canonical private query job receipt");
    }
}
