package org.pangrova.common.file;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.Objects;

/** Actual installed private Java Stage operation and its nonsecret immutable backend scope. */
@Internal
public record StagePreparationCapability(StagePublicationMode mode, String backendSha256) {
    public StagePreparationCapability {
        Objects.requireNonNull(mode, "Stage preparation publication mode");
        if (!Sha256Digests.isSha256Hex(backendSha256)) {
            throw new IllegalArgumentException("Stage preparation requires a canonical backend scope");
        }
    }

    public boolean matches(StagePublicationMode requiredMode, String requiredBackendSha256) {
        return mode == requiredMode && Sha256Digests.equalSha256(backendSha256, requiredBackendSha256);
    }
}
