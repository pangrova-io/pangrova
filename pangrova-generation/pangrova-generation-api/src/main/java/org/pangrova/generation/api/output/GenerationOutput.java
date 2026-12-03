package org.pangrova.generation.api.output;

import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StorageType;

import java.net.URI;
import java.util.Objects;
import java.util.Optional;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Immutable object metadata emitted directly by a Native background task. */
public record GenerationOutput(
        String objectId,
        String opaqueUri,
        String objectRole,
        String sourceObjectId,
        int ordinal,
        GenerationOutputScope scope,
        long sizeBytes,
        long rowCount,
        String checksumSha256,
        String encryptionKeyRef,
        String s3VersionId,
        Optional<ExactObjectRevision> exactRevision) {

    public GenerationOutput(String objectId, String opaqueUri, String objectRole, String sourceObjectId,
            int ordinal, GenerationOutputScope scope, long sizeBytes, long rowCount,
            String checksumSha256, String encryptionKeyRef, String s3VersionId) {
        this(objectId, opaqueUri, objectRole, sourceObjectId, ordinal, scope, sizeBytes, rowCount,
                checksumSha256, encryptionKeyRef, s3VersionId, Optional.empty());
    }

    // Historical outputs remain readable but have no reclaim authority.
    public GenerationOutput(String objectId, String opaqueUri, String objectRole, String sourceObjectId,
            int ordinal, GenerationOutputScope scope, long sizeBytes, long rowCount,
            String checksumSha256, String encryptionKeyRef) {
        this(objectId, opaqueUri, objectRole, sourceObjectId, ordinal, scope, sizeBytes, rowCount,
                checksumSha256, encryptionKeyRef, "");
    }

    public GenerationOutput {
        requireText(objectId, "objectId");
        requireText(opaqueUri, "opaqueUri");
        requireText(objectRole, "objectRole");
        requireText(sourceObjectId, "sourceObjectId");
        requireText(checksumSha256, "checksumSha256");
        if (scope == null) {
            throw new IllegalArgumentException("scope must not be null");
        }
        if (ordinal < 0 || sizeBytes <= 0 || rowCount < 0) {
            throw new IllegalArgumentException("invalid artifact object counters");
        }
        if (!checksumSha256.matches("[0-9a-fA-F]{64}")) {
            throw new IllegalArgumentException("checksumSha256 must be 64 hexadecimal characters");
        }
        if (s3VersionId == null || (!s3VersionId.isEmpty() && (!opaqueUri.startsWith("s3://")
                || s3VersionId.isBlank() || s3VersionId.equals("null")
                || s3VersionId.chars().anyMatch(Character::isISOControl)
                || s3VersionId.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 1024))) {
            throw new IllegalArgumentException("Invalid write-time S3 object version");
        }
        Objects.requireNonNull(exactRevision, "exactRevision");
        if (exactRevision.isPresent()) {
            requireRevision(opaqueUri, sizeBytes, s3VersionId, exactRevision.orElseThrow());
        }
        if (encryptionKeyRef == null) {
            throw new IllegalArgumentException("encryptionKeyRef must not be null");
        }
    }

    /** Attaches the exact owner-derived route proof, never a later HEAD result. */
    public GenerationOutput withExactRevision(ExactObjectRevision revision) {
        if (exactRevision.isPresent()) {
            throw new IllegalArgumentException("Artifact already has an exact revision");
        }
        return new GenerationOutput(objectId, opaqueUri, objectRole, sourceObjectId, ordinal, scope,
                sizeBytes, rowCount, checksumSha256, encryptionKeyRef, s3VersionId, Optional.of(revision));
    }

    /** Existing Native artifact envelopes are explicitly S3-only, not a generic version channel. */
    public String wireS3VersionId() {
        if (exactRevision.isPresent() && exactRevision.orElseThrow().provider() != StorageType.S3) {
            throw new IllegalArgumentException("This artifact wire contract cannot carry another provider revision");
        }
        return s3VersionId;
    }

    private static void requireRevision(String uri, long size, String legacyS3, ExactObjectRevision revision) {
        if (!matchesObjectUri(URI.create(uri), revision) || revision.sizeBytes() != size
                || (revision.provider() == StorageType.S3 && !revision.versionId().equals(legacyS3))
                || (revision.provider() == StorageType.OSS && !legacyS3.isEmpty())) {
            throw new IllegalArgumentException("Artifact receipt does not match immutable object metadata");
        }
    }

    private static boolean matchesObjectUri(URI object, ExactObjectRevision revision) {
        String scheme = revision.provider() == StorageType.S3 ? "s3" : "oss";
        return scheme.equals(object.getScheme()) && object.getHost() != null && object.getUserInfo() == null
                && object.getPort() == -1 && object.getQuery() == null && object.getFragment() == null
                && ("/" + revision.objectKey()).equals(object.getRawPath()) && object.normalize().equals(object);
    }
}
