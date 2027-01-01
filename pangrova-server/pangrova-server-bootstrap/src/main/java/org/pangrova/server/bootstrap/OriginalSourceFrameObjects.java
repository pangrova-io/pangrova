package org.pangrova.server.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metastore.client.TransferObject;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;

/**
 * Writes a bounded role-specific immutable original task frame to the one configured
 * source frame provider route and returns their versioned references. The
 * deterministic key is derived from the runtime-proved execution and content
 * identities; an existing exact versioned object is only reused after exact
 * content readback. No authority or provider grant is created here.
 */
public final class OriginalSourceFrameObjects {
    private static final int MAX_FRAME_BYTES = 16 * 1024 * 1024;
    private static final String CONTENT_TYPE = "application/octet-stream";

    private OriginalSourceFrameObjects() {}

    public static TransferObject upload(byte[] content, String executionId, String taskId, Role role,
            ObjectLocation location, ObjectStoreAccessor accessor, Runnable requireLive,
            Duration maxIo) throws IOException {
        Objects.requireNonNull(content, "content");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(accessor, "accessor");
        Objects.requireNonNull(requireLive, "requireLive");
        Objects.requireNonNull(maxIo, "maxIo");
        if (executionId == null || executionId.isBlank() || executionId.length() > 128
                || content.length == 0 || content.length > (role == Role.WINNER ? 4 * 1024 * 1024 : MAX_FRAME_BYTES)
                || maxIo.isZero() || maxIo.isNegative()) {
            throw new IllegalArgumentException("Original source frame content or identity is unbounded");
        }
        policySha256(location);
        String taskSegment = switch (role) {
            case LOGICAL -> "logical";
            case REQUEST, WINNER -> {
                if (taskId == null || taskId.isBlank() || taskId.length() > 128) {
                    throw new IllegalArgumentException("Request frame requires its exact task identity");
                }
                yield Sha256Digests.sha256Hex(taskId.getBytes(StandardCharsets.UTF_8));
            }
        };
        String contentSha256 = Sha256Digests.sha256Hex(content);
        String relativePath = Sha256Digests.sha256Hex(executionId.getBytes(StandardCharsets.UTF_8))
                + "/" + role.tag + "/" + taskSegment + "/" + contentSha256 + ".pb";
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

    /** Exact committed local S3/OSS purpose mask 15. Never select a path from task content. */
    public static String policySha256(ObjectLocation route) {
        var provider = route.profile().type();
        var prefix = route.baseKey();
        if ((provider != StorageType.S3 && provider != StorageType.OSS)
                || prefix == null || prefix.length() > 800 || !prefix.matches("[A-Za-z0-9/_.=-]+")
                || java.util.Arrays.stream(prefix.split("/", -1)).anyMatch(p -> p.isEmpty() || p.equals(".") || p.equals(".."))
                || !Sha256Digests.isSha256Hex(route.revisionScopeSha256()) || route.revisionScopeSha256().matches("0{64}")) {
            throw new IllegalArgumentException("Invalid original private source frame route");
        }
        try (var bytes=new java.io.ByteArrayOutputStream(); var out=new java.io.DataOutputStream(bytes)) {
            out.write("PANGROVA-META-ORIGINAL-SOURCE-FRAME-PROVIDER-POLICY-V17\0".getBytes(StandardCharsets.US_ASCII));
            out.writeByte(provider==StorageType.S3 ? 1 : 2);
            out.write(java.util.HexFormat.of().parseHex(route.revisionScopeSha256()));
            out.writeByte(15);
            out.writeUTF(prefix);
            return Sha256Digests.sha256Hex(bytes.toByteArray());
        } catch (IOException impossible) {
            throw new IllegalStateException(impossible);
        }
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

    public enum Role {
        LOGICAL(1),
        REQUEST(2), WINNER(3);

        private final int tag;

        Role(int tag) {
            this.tag = tag;
        }
    }
}
