package org.pangrova.client.http.file;

import org.pangrova.client.http.constants.FileTime;
import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.crypto.Sha256Digests;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Caller-owned multipart state. The upload token is sensitive; this is not server status. */
public record MultipartReceipt(FileLocation location, String uploadId, long totalBytes, long partSize,
        long expiresAtEpochMillis, String contentType, List<MultipartPart> parts,
        boolean completionAttempted, Integer partAttempted, MultipartSourceManifest sourceManifest) {
    public static final int MAX_JSON_BYTES = 32 * 1024 * 1024;
    private static final Set<String> FIELDS = Set.of("location", "uploadId", "totalBytes", "partSize",
            "expiresAtEpochMillis", "contentType", "parts", "completionAttempted", "partAttempted", "sourceManifest");

    public MultipartReceipt {
        Objects.requireNonNull(location, "Multipart location");
        MultipartLimits.requirePlan(totalBytes, contentType);
        int partCount = MultipartLimits.partCount(totalBytes, partSize);
        parts = List.copyOf(parts);
        if (!MultipartLimits.boundedText(uploadId, MultipartLimits.MAX_TOKEN_BYTES)
                || expiresAtEpochMillis < 1 || expiresAtEpochMillis > FileTime.MAX_EPOCH_MILLIS
                || parts.size() > partCount || !validManifest(sourceManifest, totalBytes, partSize)) throw invalid();
        if (sourceManifest == null && (!parts.isEmpty() || completionAttempted || partAttempted != null)) {
            throw invalid();
        }
        long offset = validateParts(parts, sourceManifest, totalBytes, partSize);
        validateIntent(partAttempted, completionAttempted, parts.size(), offset, totalBytes);
    }

    private static long validateParts(List<MultipartPart> parts, MultipartSourceManifest sourceManifest,
            long totalBytes, long partSize) {
        long offset = 0;
        for (int index = 0; index < parts.size(); index++) {
            MultipartPart part = parts.get(index);
            if (part.number() != index + 1 || part.size() != Math.min(partSize, totalBytes - offset)
                    || sourceManifest == null
                    || !Sha256Digests.equalSha256(part.sourceSha256(), sourceManifest.partSha256().get(index))) {
                throw invalid();
            }
            offset += part.size();
        }
        return offset;
    }

    private static void validateIntent(Integer attempted, boolean completion, int accepted, long offset, long total) {
        if (completion && offset != total) throw invalid();
        if (attempted != null && (attempted != accepted + 1 || offset >= total || completion)) throw invalid();
    }

    private static boolean validManifest(MultipartSourceManifest manifest, long total, long partSize) {
        return manifest == null || (manifest.totalBytes() == total && manifest.partSize() == partSize);
    }

    /** Creates the initial receipt for an admitted multipart upload. */
    public static MultipartReceipt begin(FileLocation location, String uploadId, long total, long partSize,
            long expiry, String contentType) {
        var receipt = new MultipartReceipt(location, uploadId, total, partSize, expiry, contentType,
                List.of(), false, null, null);
        receipt.requireActive(false);
        return receipt;
    }

    public long acceptedBytes() {
        return parts.stream().mapToLong(MultipartPart::size).sum();
    }

    /** Requires the original upload to remain active at the requested operation. */
    public void requireActive(boolean allowUncertainPart) {
        if (completionAttempted) throw new IllegalStateException("Multipart completion already attempted; reconcile");
        if (partAttempted != null && !allowUncertainPart) {
            throw new IllegalStateException("Multipart part outcome uncertain; reconcile");
        }
        if (Instant.now().toEpochMilli() >= expiresAtEpochMillis) {
            throw new IllegalStateException("Multipart session expired");
        }
    }

    public void requireBound() {
        if (sourceManifest == null) throw new IllegalStateException("Multipart requires a bound source manifest");
    }

    public MultipartReceipt bound(MultipartSourceManifest manifest) {
        if (sourceManifest != null || !parts.isEmpty()) throw new IllegalStateException("Bind source exactly once");
        return new MultipartReceipt(location, uploadId, totalBytes, partSize, expiresAtEpochMillis, contentType,
                parts, false, null, manifest);
    }

    public MultipartReceipt attemptingPart() {
        return new MultipartReceipt(location, uploadId, totalBytes, partSize, expiresAtEpochMillis, contentType,
                parts, false, parts.size() + 1, sourceManifest);
    }

    /** Records one positively acknowledged part in the exact receipt order. */
    public MultipartReceipt acknowledge(MultipartPart part) {
        var accepted = new ArrayList<>(parts);
        accepted.add(part);
        return new MultipartReceipt(location, uploadId, totalBytes, partSize, expiresAtEpochMillis, contentType,
                accepted, false, null, sourceManifest);
    }

    public MultipartReceipt attemptingCompletion() {
        return new MultipartReceipt(location, uploadId, totalBytes, partSize, expiresAtEpochMillis, contentType,
                parts, true, null, sourceManifest);
    }

    /** Exact cross-client JSON; preserve only in application-approved private durable storage. */
    public String toJson() {
        var payload = new LinkedHashMap<String, Object>();
        payload.put("location", FileReceiptJson.location(location));
        payload.put("uploadId", uploadId);
        payload.put("totalBytes", totalBytes);
        payload.put("partSize", partSize);
        payload.put("expiresAtEpochMillis", expiresAtEpochMillis);
        payload.put("contentType", contentType);
        payload.put("parts", parts.stream().map(MultipartPart::payload).toList());
        payload.put("completionAttempted", completionAttempted);
        payload.put("partAttempted", partAttempted);
        payload.put("sourceManifest", sourceManifest == null ? null : sourceManifest.payload());
        return FileReceiptJson.encode(payload, MAX_JSON_BYTES);
    }

    /** Restores only the current exact receipt encoding; no length-only historical fallback. */
    public static MultipartReceipt fromJson(String json) {
        try {
            JsonNode root = FileReceiptJson.decode(json, MAX_JSON_BYTES);
            FileReceiptJson.requireFields(root, FIELDS);
            JsonNode values = root.get("parts");
            if (!values.isArray() || values.size() > MultipartLimits.MAX_PARTS) throw invalid();
            var parts = new ArrayList<MultipartPart>(values.size());
            for (JsonNode value : values) parts.add(MultipartPart.fromPayload(value));
            JsonNode manifest = root.get("sourceManifest");
            Integer attempted = root.get("partAttempted").isNull() ? null
                    : Math.toIntExact(FileReceiptJson.integer(root, "partAttempted"));
            return new MultipartReceipt(FileReceiptJson.location(root.get("location")),
                    FileReceiptJson.text(root, "uploadId"), FileReceiptJson.integer(root, "totalBytes"),
                    FileReceiptJson.integer(root, "partSize"), FileReceiptJson.integer(root, "expiresAtEpochMillis"),
                    FileReceiptJson.text(root, "contentType"), parts, FileReceiptJson.bool(root, "completionAttempted"),
                    attempted, manifest.isNull() ? null : MultipartSourceManifest.fromPayload(manifest));
        } catch (IllegalArgumentException | ArithmeticException malformed) {
            throw invalid();
        }
    }

    @Override
    public String toString() {
        return "MultipartReceipt[location=" + location + ", acceptedBytes=" + acceptedBytes() + "]";
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid multipart receipt or source commitment");
    }
}
