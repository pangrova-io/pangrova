package org.pangrova.protocol.stage;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.IOException;
import java.util.Base64;
import java.util.Objects;
import java.util.UUID;

/** Bounds the independently resolved original issuance on the registered Worker control channel. */
@Internal
public final class FrozenStageReadSourceExchange {
    public static final String PATH = "/v1/internal/frozen-stage-file-read-source";
    public static final String CLAIM_PATH = "/v1/internal/frozen-stage-file-read-claim";
    public static final String JOINED_PATH = "/v1/internal/frozen-stage-file-read-joined";
    public static final String STOPPED_PATH = "/v1/internal/frozen-stage-file-read-stopped";
    public static final String DRAINED_PATH = "/v1/internal/frozen-stage-file-read-drained";
    public static final String CHECK_PATH = "/v1/internal/frozen-stage-file-read-check";
    public static final String PAGE_PATH = "/v1/internal/frozen-stage-file-read-page";
    public static final int PAGE_SIZE = 16;
    public static final int MAX_PAGE_BYTES = 256 * 1024;
    public static final int MAX_BYTES = 32 * 1024;
    private static final int MAX_SEAL_CHARS = 16 * 1024;

    private FrozenStageReadSourceExchange() {}

    /** Canonical offset from the original, immutable manifest order. */
    public record PageRequest(FrozenStageReadCommand command, int offset) {
        public PageRequest {
            Objects.requireNonNull(command);
            if (offset < 0 || offset % PAGE_SIZE != 0) {
                throw new IllegalArgumentException("Expected a fixed frozen FILE page boundary");
            }
        }
    }

    /** Proof of a registered Worker's current DB-backed read claim; not a FILE capability. */
    public record Claimed(FrozenStageReadCommand command) {
        public Claimed { Objects.requireNonNull(command); }

        /** Rejects any response belonging to a different original event or checksum. */
        public void require(FrozenStageReadCommand original) {
            if (!command.equals(original)) throw new IllegalStateException("Frozen FILE claim differs from its origin");
        }
    }

    /** The original Worker joined its claim without opening the storage owner. */
    public record StoppedBeforeStorage(FrozenStageReadCommand command) {
        public StoppedBeforeStorage { Objects.requireNonNull(command); }
    }

    /** A failed read whose dedicated storage owner and original claim actually joined. */
    public record StoppedAfterStorageJoined(FrozenStageReadCommand command) {
        public StoppedAfterStorageJoined { Objects.requireNonNull(command); }
    }

    /** No physical locations or provider credentials are sent when observing the exact issuance. */
    public record Opened(UUID issuanceEventId, String sealBase64, ExecutionAnchor parent, UUID importId,
            String manifestSha256, String rowManifestSha256, String backendSha256, int expectedFiles,
            long maxReadBytes) {
        public Opened {
            Objects.requireNonNull(issuanceEventId);
            Objects.requireNonNull(parent);
            Objects.requireNonNull(importId);
            if (sealBase64 == null || sealBase64.isEmpty() || sealBase64.length() > MAX_SEAL_CHARS) {
                throw new IllegalArgumentException("Frozen FILE read requires its bounded original seal");
            }
        }

        /** Projects original Coordinator-issued evidence, not a claim or a roster. */
        public static Opened from(FrozenStageReadCommand command, FrozenStageReadAssignment read) {
            if (!command.equals(FrozenStageReadCommand.from(command.issuanceEventId(), read))) {
                throw new IllegalArgumentException("Frozen FILE read does not match the original source command");
            }
            return new Opened(command.issuanceEventId(), Base64.getEncoder().encodeToString(read.seal().toByteArray()),
                    read.parent(), read.importId(), read.manifestSha256(), read.rowManifestSha256(),
                    read.backendSha256(), read.expectedFiles(), read.maxReadBytes());
        }

        /** Reopens only the exact independently observed issuance matching the original locator. */
        public FrozenStageReadAssignment reopen(FrozenStageReadCommand command) throws IOException {
            try {
                byte[] encoded = Base64.getDecoder().decode(sealBase64);
                var seal = TaskAdmissionSealRequest.parseFrom(encoded);
                if (!java.util.Arrays.equals(seal.toByteArray(), encoded)) {
                    throw new IllegalArgumentException("Noncanonical frozen FILE read seal");
                }
                var assignment = new FrozenStageReadAssignment(seal, parent, importId, manifestSha256,
                        rowManifestSha256, backendSha256, expectedFiles, maxReadBytes);
                if (!command.equals(FrozenStageReadCommand.from(issuanceEventId, assignment))) {
                    throw new IllegalArgumentException("Frozen FILE read differs from the original command");
                }
                return assignment;
            } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
                throw new IOException("Invalid original frozen FILE read evidence", malformed);
            }
        }

        @Override public String toString() { return "FrozenStageReadSourceExchange.Opened[identity=REDACTED]"; }
    }
}
