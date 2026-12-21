package org.pangrova.common.file;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Optional;

/**
 * Immutable remote object identity, not a mutable ETag, authorization, content checksum or GC proof.
 * The scope digest identifies the non-secret routing authority that owned the acknowledged revision.
 */
@Experimental
public record ExactObjectRevision(StorageType provider, String scopeSha256, String objectKey,
        String versionId, long sizeBytes) {

    /** Match the original provider, canonical key and length without an auxiliary S3 version column. */
    public boolean matchesLocation(String location, long bytes) {
        String scheme = provider == StorageType.S3 ? "s3" : "oss";
        return sizeBytes == bytes && matchesObjectUri(StorageObjectScope.canonical(scheme, location),
                provider, objectKey);
    }

    /** Validate the persisted projection. Authorization and the accepted root remain with the caller. */
    public boolean matchesArtifact(URI uri, long bytes, String s3VersionId) {
        return sizeBytes == bytes && matchesObjectUri(uri, provider, objectKey)
                && (provider == StorageType.S3 ? versionId.equals(s3VersionId) : "".equals(s3VersionId));
    }

    private static boolean matchesObjectUri(URI object, StorageType provider, String objectKey) {
        String scheme = provider == StorageType.S3 ? "s3" : "oss";
        return scheme.equals(object.getScheme()) && object.getHost() != null && object.getUserInfo() == null
                && object.getPort() == -1 && object.getQuery() == null && object.getFragment() == null
                && ("/" + objectKey).equals(object.getRawPath()) && object.normalize().equals(object);
    }

    public ExactObjectRevision {
        requireTarget(provider, scopeSha256, objectKey, sizeBytes);
        requireVersionId(versionId);
    }

    /**
     * A canonical, validated destination and byte length, before any provider write.
     * This is not a revision, an authorization grant or evidence of submission.
     */
    @Experimental
    public record Target(StorageType provider, String scopeSha256, String objectKey, long sizeBytes) {
        public Target {
            requireTarget(provider, scopeSha256, objectKey, sizeBytes);
        }

        public boolean matchesUri(URI object) {
            return matchesObjectUri(object, provider, objectKey);
        }

        /** Attach only the genuine immutable version acknowledged by the provider's write. */
        public ExactObjectRevision acknowledged(String versionId) {
            return new ExactObjectRevision(provider, scopeSha256, objectKey, versionId, sizeBytes);
        }

        @Override
        public String toString() {
            return "ExactObjectRevision.Target[provider=" + provider + ", sizeBytes=" + sizeBytes
                    + ", identity=REDACTED]";
        }
    }

    private static void requireTarget(StorageType provider, String scopeSha256, String objectKey, long sizeBytes) {
        if (provider != StorageType.S3 && provider != StorageType.OSS) {
            throw new IllegalArgumentException("Exact object revisions require a qualified versioned provider");
        }
        if (!Sha256Digests.isSha256Hex(scopeSha256) || sizeBytes < 0) {
            throw new IllegalArgumentException("Invalid exact object scope or size");
        }
        requireObjectKey(objectKey);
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
                || key.indexOf('?') >= 0 || key.indexOf('#') >= 0 || key.indexOf(' ') >= 0) {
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
