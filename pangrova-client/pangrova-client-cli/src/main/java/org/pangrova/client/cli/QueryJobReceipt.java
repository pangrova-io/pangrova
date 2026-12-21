package org.pangrova.client.cli;

import org.pangrova.client.cli.enums.QueryJobResultState;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.client.query.SqlSessionIdempotencyKeys;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Private persisted submission evidence. Never render receipt content or its signed route/result tickets. */
final class QueryJobReceipt {
    static final int MAX_BYTES = 1024 * 1024;
    private static final int MAX_ROUTE_LENGTH = 4096;
    private static final int RECEIPT_VERSION = 1;
    private static final String UNKNOWN = "SUBMISSION_UNCONFIRMED";
    private static final String ACCEPTED = "ACCEPTED";
    private static final String SQL_DIGEST = "sql_sha256";
    private static final String MERGE_DIGEST = "history_merge_sha256";

    private QueryJobReceipt() {}

    static String intent(String key, String sqlSha256) throws IOException {
        return encode(UNKNOWN, key, SQL_DIGEST, sqlSha256, null, Consumption.notStarted());
    }

    static String accepted(String key, String sqlSha256, SubmitQueryResponse response) throws IOException {
        requireOwner(response);
        return encode(ACCEPTED, key, SQL_DIGEST, sqlSha256, response, Consumption.notStarted());
    }

    static String merge(String key, String digest, SubmitQueryResponse response) throws IOException {
        if (response != null) requireMergeOwner(response);
        return encode(response == null ? UNKNOWN : ACCEPTED, key, MERGE_DIGEST, digest,
                response, Consumption.notStarted());
    }

    private static String encode(String phase, String key, String digestName, String digest,
            SubmitQueryResponse response, Consumption consumption) throws IOException {
        requireIntent(key, digest);
        var fields = new LinkedHashMap<String, Object>();
        fields.put("receipt_version", RECEIPT_VERSION);
        fields.put("phase", phase);
        fields.put("idempotency_key", key);
        fields.put(digestName, digest);
        fields.put("submission", response);
        fields.put("result_consumption", consumption.wire());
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
        return readEvidence(json).submission();
    }

    static Evidence readEvidence(String json) {
        try {
            var mapper = JsonMapperFactory.create().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
            JsonNode root = readRoot(mapper, json);
            String key = root.path("idempotency_key").textValue();
            boolean merge = root.has(MERGE_DIGEST);
            String digest = root.path(merge ? MERGE_DIGEST : SQL_DIGEST).textValue();
            requireIntent(key, digest);
            var result = Consumption.read(root.get("result_consumption"));
            if (UNKNOWN.equals(root.path("phase").textValue()) && root.get("submission").isNull()) {
                if (result.state() != QueryJobResultState.NOT_STARTED) throw invalid();
                throw new IllegalStateException(
                        "Query submission outcome is unconfirmed; never resubmit automatically");
            }
            if (!ACCEPTED.equals(root.path("phase").textValue())) throw invalid();
            SubmitQueryResponse response = readSubmission(mapper, root.get("submission"));
            if (merge) {
                requireMergeOwner(response);
                if (result.state() != QueryJobResultState.NOT_STARTED) throw invalid();
            }
            return new Evidence(key, digest, response, result, merge);
        } catch (IOException | IllegalArgumentException malformed) {
            throw invalid();
        }
    }

    private static JsonNode readRoot(ObjectMapper mapper, String json) throws IOException {
        if (json == null || json.length() > MAX_BYTES || json.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES) {
            throw invalid();
        }
        JsonNode root = mapper.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(json);
        if (root == null || !root.isObject() || root.size() != 6
                || !root.path("receipt_version").isInt()
                || root.path("receipt_version").intValue() != RECEIPT_VERSION || !root.has("submission")
                || !root.has("result_consumption")) {
            throw invalid();
        }
        return root;
    }

    private static SubmitQueryResponse readSubmission(ObjectMapper mapper, JsonNode wire) throws IOException {
        SubmitQueryResponse response = mapper.readerFor(SubmitQueryResponse.class)
                .with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).readValue(wire);
        requireOwner(response);
        if (!wire.equals(mapper.valueToTree(response))) throw invalid();
        return response;
    }

    record Evidence(String key, String digest, SubmitQueryResponse submission, Consumption consumption,
            boolean historyMerge) {
        Evidence claim(Path output, Path draft) {
            requireUnclaimed();
            return new Evidence(key, digest, submission, Consumption.claim(output, draft), false);
        }

        Evidence noResult() {
            requireUnclaimed();
            return new Evidence(key, digest, submission, Consumption.noResult(), false);
        }

        Evidence complete(long rows, long bytes, String sha256) {
            if (consumption.state() != QueryJobResultState.CLAIM_UNCONFIRMED) throw invalid();
            return new Evidence(key, digest, submission, Consumption.complete(
                    consumption.outputPath(), rows, bytes, sha256), false);
        }

        void requireUnclaimed() {
            if (historyMerge) throw new IllegalStateException("History merge has no result. Use status or await");
            if (consumption.state() != QueryJobResultState.NOT_STARTED) {
                throw new IllegalStateException(
                        "Query result already claimed or completed; never replay automatically");
            }
        }

        String encode() throws IOException {
            requireOwner(submission);
            return historyMerge ? merge(key, digest, submission)
                    : QueryJobReceipt.encode(ACCEPTED, key, SQL_DIGEST, digest, submission, consumption);
        }
    }

    record Consumption(QueryJobResultState state, String outputPath, String draftPath, Long rows, Long bytes, String
            sha256) {
        Consumption {
            Objects.requireNonNull(state, "Result consumption state");
            boolean valid = switch (state) {
                case NOT_STARTED, NO_RESULT -> outputPath == null && draftPath == null
                        && emptyIntegrity(rows, bytes, sha256);
                case CLAIM_UNCONFIRMED -> validClaim(outputPath, draftPath) && emptyIntegrity(rows, bytes, sha256);
                case CONSUMED -> validCompletion(outputPath, draftPath, rows, bytes, sha256);
            };
            if (!valid) throw invalid();
        }

        private static boolean emptyIntegrity(Long rows, Long bytes, String sha256) {
            return rows == null && bytes == null && sha256 == null;
        }

        private static boolean validClaim(String outputPath, String draftPath) {
            Path output = canonicalPath(outputPath);
            Path draft = canonicalPath(draftPath);
            return !output.equals(draft)
                    && LocalReceiptStore.parent(output).equals(LocalReceiptStore.parent(draft));
        }

        private static boolean validCompletion(String outputPath, String draftPath, Long rows, Long bytes,
                String sha256) {
            canonicalPath(outputPath);
            return draftPath == null && rows != null && rows >= 0 && bytes != null && bytes > 0
                    && Sha256Digests.isSha256Hex(sha256);
        }

        static Consumption notStarted() {
            return new Consumption(QueryJobResultState.NOT_STARTED, null, null, null, null, null);
        }

        static Consumption noResult() {
            return new Consumption(QueryJobResultState.NO_RESULT, null, null, null, null, null);
        }

        static Consumption claim(Path output, Path draft) {
            return new Consumption(QueryJobResultState.CLAIM_UNCONFIRMED, output.toString(), draft.toString(),
                    null, null, null);
        }

        static Consumption complete(String output, long rows, long bytes, String sha256) {
            return new Consumption(QueryJobResultState.CONSUMED, output, null, rows, bytes, sha256);
        }

        Map<String, Object> wire() {
            var fields = new LinkedHashMap<String, Object>();
            fields.put("state", state.name());
            fields.put("output_path", outputPath);
            fields.put("draft_path", draftPath);
            fields.put("rows", rows);
            fields.put("bytes", bytes);
            fields.put("sha256", sha256);
            return fields;
        }

        static Consumption read(JsonNode node) {
            if (node == null || !node.isObject() || node.size() != 6
                    || !node.path("state").isTextual()) throw invalid();
            var result = new Consumption(QueryJobResultState.valueOf(node.get("state").textValue()),
                    nullableText(node.get("output_path")), nullableText(node.get("draft_path")),
                    nullableLong(node.get("rows")), nullableLong(node.get("bytes")), nullableText(node.get("sha256")));
            return result;
        }

        private static Path canonicalPath(String value) {
            if (value == null) throw invalid();
            Path path = Path.of(value);
            if (!path.isAbsolute() || !LocalReceiptStore.absoluteFile(path).toString().equals(value)) throw invalid();
            return path;
        }

        private static String nullableText(JsonNode field) {
            if (field == null || !(field.isNull() || field.isTextual())) throw invalid();
            return field.textValue();
        }

        private static Long nullableLong(JsonNode field) {
            if (field == null || !(field.isNull() || field.isIntegralNumber() && field.canConvertToLong())) {
                throw invalid();
            }
            return field.isNull() ? null : field.longValue();
        }
    }

    private static void requireIntent(String key, String sqlSha256) {
        SqlSessionIdempotencyKeys.requireValid(key);
        if (!Sha256Digests.isSha256Hex(sqlSha256)) throw invalid();
    }

    private static void requireMergeOwner(SubmitQueryResponse response) {
        requireOwner(response);
        String ticket = response.ownerEndpoint().routeTicket();
        if (ticket == null || ticket.isEmpty() || ticket.length() > MAX_ROUTE_LENGTH
                || !ticket.chars().allMatch(c -> c >= '!' && c <= '~')
                || !"QUEUED".equals(response.state()) || !response.columnNames().isEmpty()
                || response.resultDisposition() != org.pangrova.common.enums.ResultDisposition.PENDING) {
            throw invalid();
        }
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
