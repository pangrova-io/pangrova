package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metastore.client.TransferObject;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;

/**
 * Writes the two exact immutable original task frames to the one configured
 * source frame provider route and returns their versioned references. The
 * deterministic key is derived from the runtime-proved execution and content
 * identities; an existing exact versioned object is only reused after exact
 * content readback. No authority or provider grant is created here.
 */
final class CoordinatorMetaSourceFrameObjects {
    private static final int MAX_FRAME_BYTES = 16 * 1024 * 1024;
    private static final String CONTENT_TYPE = "application/octet-stream";

    private CoordinatorMetaSourceFrameObjects() {}

    static TransferObject upload(byte[] content, String executionId, String taskId, Role role,
            ObjectLocation location, ObjectStoreAccessorProvider provider, Runnable requireLive,
            Duration maxIo) throws IOException {
        Objects.requireNonNull(content, "content");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(provider, "provider");
        Objects.requireNonNull(requireLive, "requireLive");
        Objects.requireNonNull(maxIo, "maxIo");
        if (executionId == null || executionId.isBlank() || executionId.length() > 128
                || content.length == 0 || content.length > MAX_FRAME_BYTES
                || maxIo.isZero() || maxIo.isNegative()) {
            throw new IllegalArgumentException("Original source frame content or identity is unbounded");
        }
        if (provider.storageType() != location.profile().type()) {
            throw new IllegalArgumentException("Source frame accessor differs from its configured route");
        }
        var policy = CoordinatorMetaSourceQualification.FramePolicy.fromConfiguredLocation(location);
        if (provider.storageType() != policy.provider()) {
            throw new IllegalArgumentException("Source frame provider differs from its configured route");
        }
        String taskSegment = switch (role) {
            case LOGICAL -> "logical";
            case REQUEST -> {
                if (taskId == null || taskId.isBlank() || taskId.length() > 128) {
                    throw new IllegalArgumentException("Request frame requires its exact task identity");
                }
                yield Sha256Digests.sha256Hex(taskId.getBytes(StandardCharsets.UTF_8));
            }
        };
        String contentSha256 = Sha256Digests.sha256Hex(content);
        String relativePath = Sha256Digests.sha256Hex(executionId.getBytes(StandardCharsets.UTF_8))
                + "/" + role.tag + "/" + taskSegment + "/" + contentSha256 + ".pb";
        ObjectStoreAccessor accessor = provider.accessor(location.profile());
        if (!accessor.supportsReservedPut(location) || !accessor.supportsExactVersionReads()) {
            throw new IllegalStateException(
                    "Source frame provider route requires exact versioned reserved writes and reads");
        }
        var intent = ReservedObjectTransfer.preflight(accessor, location, relativePath,
                content.length, contentSha256);
        requireLive.run();
        ExactObjectRevision existing = existingRevision(accessor, location, relativePath);
        if (existing != null) {
            if (existing.sizeBytes() != content.length) {
                throw new IOException("Existing source frame object has a different exact size");
            }
            var verified = ReservedObjectTransfer.verifyOriginal(accessor, location, relativePath,
                    intent, existing, requireLive);
            return verified(verified, contentSha256);
        }
        requireLive.run();
        var original = ReservedObjectTransfer.putOriginal(accessor, location, relativePath,
                intent.target(), new ByteArrayInputStream(content), CONTENT_TYPE, maxIo);
        var verified = ReservedObjectTransfer.verifyOriginal(accessor, location, relativePath,
                intent, original, requireLive);
        return verified(verified, contentSha256);
    }

    private static ExactObjectRevision existingRevision(ObjectStoreAccessor accessor,
            ObjectLocation location, String relativePath) {
        try {
            return accessor.headExactVersion(location, relativePath);
        } catch (PangrovaException missing) {
            if (missing.getErrorCode() == PangrovaErrorCode.FILE_OBJECT_NOT_FOUND) {
                return null;
            }
            throw missing;
        }
    }

    private static TransferObject verified(ReservedObjectTransfer.Verified verified, String expectedSha256)
            throws IOException {
        if (!Sha256Digests.equalSha256(expectedSha256, verified.sha256())) {
            throw new IOException("Source frame readback differs from its exact content digest");
        }
        return new TransferObject(verified.revision(), verified.sha256());
    }

    enum Role {
        LOGICAL(1),
        REQUEST(2);

        private final int tag;

        Role(int tag) {
            this.tag = tag;
        }
    }
}
