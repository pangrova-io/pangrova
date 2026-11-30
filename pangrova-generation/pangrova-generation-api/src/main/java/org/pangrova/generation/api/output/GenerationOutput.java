package org.pangrova.generation.api.output;

import org.pangrova.generation.api.enums.GenerationOutputScope;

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
        String s3VersionId) {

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
        if (encryptionKeyRef == null) {
            throw new IllegalArgumentException("encryptionKeyRef must not be null");
        }
    }
}
