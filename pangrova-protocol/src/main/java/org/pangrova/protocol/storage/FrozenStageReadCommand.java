package org.pangrova.protocol.storage;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.CompactionStageFrames;

import java.io.IOException;
import java.io.InputStream;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

/** Private locator only: object locations, budgets and authorization are independently resolved. */
@Internal
public record FrozenStageReadCommand(UUID issuanceEventId, String admissionSha256) {
    public static final String PATH = "/v1/task/copy-stage/frozen-file-read";
    public static final int MAX_BYTES = 4096;

    public FrozenStageReadCommand {
        Objects.requireNonNull(issuanceEventId);
        Sha256Digests.requireSha256(admissionSha256, "original frozen FILE read");
    }

    /** Projects the original event and checksum without any provider or admission credentials. */
    public static FrozenStageReadCommand from(UUID issuanceEventId, FrozenStageReadAssignment assignment) {
        var checksum = assignment.seal().getCanonicalRequestChecksum().getDigest();
        return new FrozenStageReadCommand(issuanceEventId, HexFormat.of().formatHex(checksum.toByteArray()));
    }

    /** Decodes the complete bounded private request before any authority or storage access. */
    public static FrozenStageReadCommand decode(InputStream body) throws IOException {
        var request = CompactionStageFrames.read(body, MAX_BYTES, FrozenStageReadCommand.class);
        if (request == null) throw new IOException("Missing original frozen FILE read locator");
        return request;
    }

    /** Joined read observation only. No child task or publication can use it as authority. */
    public record Observation(UUID issuanceEventId, String admissionSha256, long verifiedBytes) {
        public Observation {
            Objects.requireNonNull(issuanceEventId);
            Sha256Digests.requireSha256(admissionSha256, "original frozen FILE read");
            if (verifiedBytes < 0) throw new IllegalArgumentException("Expected nonnegative verified bytes");
        }

        /** Confirms that this observation belongs to the original read and budget. */
        public void require(FrozenStageReadCommand original, long maxReadBytes) {
            if (!original.issuanceEventId().equals(issuanceEventId)
                    || !Sha256Digests.equalSha256(original.admissionSha256(), admissionSha256)
                    || verifiedBytes > maxReadBytes) {
                throw new IllegalStateException("Stage FILE observation differs from the original read");
            }
        }
    }

    @Override public String toString() { return "FrozenStageReadCommand[identity=REDACTED]"; }
}
