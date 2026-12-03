package org.pangrova.common.file;

import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.Objects;
import java.util.Set;

/** Actual installed Java Stage operation, immutable backend scope and source policy. */
@Internal
public record StagePreparationCapability(StagePublicationMode mode, String backendSha256,
        long maxSourceBytes, Set<String> allowedMimeTypes) {
    private static final int MAX_MIME_TYPES = 128;
    private static final int MAX_MIME_TYPE_LENGTH = 128;
    private static final int MIN_VISIBLE_ASCII = 33;
    private static final int MAX_VISIBLE_ASCII = 126;

    public StagePreparationCapability {
        Objects.requireNonNull(mode, "Stage preparation publication mode");
        if (!Sha256Digests.isSha256Hex(backendSha256)) {
            throw new IllegalArgumentException("Stage preparation requires a canonical backend scope");
        }
        allowedMimeTypes = Set.copyOf(allowedMimeTypes);
        if (maxSourceBytes <= 0 || allowedMimeTypes.isEmpty() || allowedMimeTypes.size() > MAX_MIME_TYPES
                || allowedMimeTypes.stream().anyMatch(StagePreparationCapability::invalidMimeType)) {
            throw new IllegalArgumentException("Stage preparation requires its exact bounded source policy");
        }
    }

    private static boolean invalidMimeType(String value) {
        return value.isEmpty() || value.length() > MAX_MIME_TYPE_LENGTH
                || value.chars().anyMatch(c -> c < MIN_VISIBLE_ASCII || c > MAX_VISIBLE_ASCII);
    }

    @Override
    public Set<String> allowedMimeTypes() { return Set.copyOf(allowedMimeTypes); }

    /** A scheduler uses this only for preparation, never to skip an existing cleanup obligation. */
    public boolean supportsSource(long sizeBytes, String mimeType) {
        return sizeBytes >= 0 && sizeBytes <= maxSourceBytes && mimeType != null
                && allowedMimeTypes.contains(mimeType);
    }

    public boolean matches(StagePublicationMode requiredMode, String requiredBackendSha256) {
        return mode == requiredMode && Sha256Digests.equalSha256(backendSha256, requiredBackendSha256);
    }
}
