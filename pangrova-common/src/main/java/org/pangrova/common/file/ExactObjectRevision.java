package org.pangrova.common.file;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;

import java.nio.charset.StandardCharsets;
import java.util.Optional;

/**
 * Immutable remote object identity, not a mutable ETag, authorization, content checksum or GC proof.
 * The scope digest identifies the non-secret routing authority that owned the acknowledged revision.
 */
@Experimental
public record ExactObjectRevision(StorageType provider, String scopeSha256, String objectKey,
        String versionId, long sizeBytes) {

    public ExactObjectRevision {
        if (provider != StorageType.S3 && provider != StorageType.OSS) {
            throw new IllegalArgumentException("Exact object revisions require a qualified versioned provider");
        }
        if (!Sha256Digests.isSha256Hex(scopeSha256) || sizeBytes < 0) {
            throw new IllegalArgumentException("Invalid exact object scope or size");
        }
        requireObjectKey(objectKey);
        requireVersionId(versionId);
    }

    /** Restore an all-or-none durable identity; partial metadata never means a legacy object. */
    public static Optional<ExactObjectRevision> restore(String provider, String scope, String key,
            String version, long sizeBytes) {
        if (provider == null && scope == null && key == null && version == null) {
            return Optional.empty();
        }
        if (provider == null || scope == null || key == null || version == null) {
            throw new IllegalArgumentException("Incomplete durable exact revision");
        }
        return Optional.of(new ExactObjectRevision(StorageType.valueOf(provider), scope, key, version, sizeBytes));
    }

    private static void requireObjectKey(String key) {
        if (!boundedUtf8(key, 1024) || key.indexOf('%') >= 0 || key.indexOf('\\') >= 0
                || key.indexOf('?') >= 0 || key.indexOf('#') >= 0) {
            throw new IllegalArgumentException("Invalid canonical object key");
        }
        for (String part : key.split("/", -1)) {
            if (part.isEmpty() || ".".equals(part) || "..".equals(part)) {
                throw new IllegalArgumentException("Invalid canonical object key segment");
            }
        }
    }

    private static void requireVersionId(String value) {
        if (!boundedUtf8(value, 1024) || "null".equals(value) || value.indexOf(' ') >= 0) {
            throw new IllegalArgumentException("Exact object revision lacks an immutable version id");
        }
    }

    private static boolean boundedUtf8(String value, int maxBytes) {
        return value != null && !value.isBlank() && value.length() <= maxBytes
                && StandardCharsets.UTF_8.newEncoder().canEncode(value)
                && value.getBytes(StandardCharsets.UTF_8).length <= maxBytes
                && value.codePoints().noneMatch(Character::isISOControl);
    }

    @Override
    public String toString() {
        return "ExactObjectRevision[provider=" + provider + ", sizeBytes=" + sizeBytes + ", identity=REDACTED]";
    }
}
