package org.pangrova.file.api.profile;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.StorageType;

import org.pangrova.filesystem.api.profile.StorageProfile;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Immutable identity of one storage-profile definition, including after DROP/re-CREATE. */
@Experimental
public record StorageProfileRevision(StorageProfile profile, String incarnationId, long revision) {

    public StorageProfileRevision {
        Objects.requireNonNull(profile, "profile must not be null");
        Objects.requireNonNull(incarnationId, "incarnationId must not be null");
        UUID.fromString(incarnationId);
        if (revision <= 0) {
            throw new IllegalArgumentException("storage profile revision must be positive");
        }
    }

    /**
     * Freeze the non-secret settings from this precise definition, never a lookup by mutable profile name.
     * A profile policy is not permission or proof that a task, storage role or SDK supports the operation.
     */
    public Optional<MultipartWrite> multipartWrite() {
        if (!profile.requestsVerifiedMultipart()) return Optional.empty();
        return Optional.of(new MultipartWrite(profile.name(), incarnationId, revision, profile.type(),
                profile.options().get(StorageProfile.SSE_TYPE),
                profile.options().getOrDefault(StorageProfile.SSE_KEY, ""),
                Optional.ofNullable(profile.expectedBucketOwner())));
    }

    /** Original definition identity and storage settings only. No endpoint, URL, credentials or read grant. */
    public record MultipartWrite(String profileName, String incarnationId, long revision,
            StorageType storageType, String encryption, String kmsKeyId,
            Optional<String> expectedBucketOwner) {}
}
