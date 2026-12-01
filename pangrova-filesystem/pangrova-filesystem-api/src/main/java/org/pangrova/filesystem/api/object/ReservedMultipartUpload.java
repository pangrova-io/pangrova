package org.pangrova.filesystem.api.object;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.file.ExactObjectRevision;

/**
 * Durable, non-credential identity of a single originally acknowledged upload at a reserved key.
 * Restoring this identity does not authorize I/O or prove that the provider session is still open.
 * Only the current durable owner may resume the exact upload; never start a replacement upload
 * for the same reservation on an ambiguous initiation or completion.
 */
@Experimental
public record ReservedMultipartUpload(ExactObjectRevision.Target target, String uploadId) {
    private static final int MAX_UPLOAD_ID_BYTES = 4096;
    private static final long MAX_MULTIPART_BYTES = 10_000L * 5 * 1024 * 1024 * 1024;

    public ReservedMultipartUpload {
        Objects.requireNonNull(target, "target");
        requireSize(target.sizeBytes());
        if (uploadId == null || uploadId.isBlank()
                || uploadId.length() > MAX_UPLOAD_ID_BYTES
                || !StandardCharsets.UTF_8.newEncoder().canEncode(uploadId)
                || uploadId.getBytes(StandardCharsets.UTF_8).length > MAX_UPLOAD_ID_BYTES
                || uploadId.codePoints().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Invalid reserved multipart upload identity");
        }
    }

    /** Reject impossible sizes before an initiation request can create provider state. */
    public static void requireSize(long sizeBytes) {
        if (sizeBytes <= 0 || sizeBytes > MAX_MULTIPART_BYTES) {
            throw new IllegalArgumentException("Invalid reserved multipart object length");
        }
    }

    /** Resolve using the current authorized location, without treating the durable identity as credentials. */
    public MultipartUpload resolve(ObjectLocation location, String relativePath) {
        if (!target.equals(location.exactTarget(relativePath, target.sizeBytes()))) {
            throw new IllegalArgumentException("Reserved multipart upload differs from its admitted target");
        }
        return new MultipartUpload(uploadId, location, relativePath);
    }

    @Override
    public String toString() {
        return "ReservedMultipartUpload[target=" + target + ", uploadId=REDACTED]";
    }
}
