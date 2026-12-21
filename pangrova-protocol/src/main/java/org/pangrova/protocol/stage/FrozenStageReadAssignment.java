package org.pangrova.protocol.stage;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

/** Immutable fields from the exact issued read; this descriptor grants no permissions. */
@Internal
public record FrozenStageReadAssignment(TaskAdmissionSealRequest seal, ExecutionAnchor parent, UUID importId,
        String manifestSha256, String rowManifestSha256, String backendSha256, int expectedFiles, long maxReadBytes) {
    public FrozenStageReadAssignment {
        Objects.requireNonNull(seal);
        Objects.requireNonNull(importId);
        Objects.requireNonNull(parent);
        CanonicalTaskAdmissionSeals.validate(seal, seal.getAttempt().getTaskId());
        Sha256Digests.requireSha256(manifestSha256, "Stage source manifest");
        Sha256Digests.requireSha256(rowManifestSha256, "Stage row manifest");
        Sha256Digests.requireSha256(backendSha256, "Stage FILE storage scope");
        var attempt = seal.getAttempt();
        var owner = attempt.getExecutionOwner();
        if (!parent.executionId().equals(attempt.getQueryOrJobId())
                || !parent.ownerId().equals(owner.getOwnerId())
                || !parent.ownerIncarnation().equals(owner.getOwnerIncarnation())
                || parent.fencingToken() != owner.getFencingToken()
                || seal.getDeadlineEpochMs() > parent.expiresAt().toEpochMilli()
                || !attempt.hasWorkerExecutionIdentity() || expectedFiles <= 0
                || expectedFiles > StageSourceSelection.MAX_SOURCES || maxReadBytes < 0) {
            throw new IllegalArgumentException("Invalid issued Stage FILE read assignment");
        }
        WorkerExecutionIdentity.from(attempt.getWorkerExecutionIdentity());
        if (!seal.getCanonicalRequestChecksum().equals(checksum(seal, importId, manifestSha256,
                rowManifestSha256, backendSha256, expectedFiles, maxReadBytes))) {
            throw new IllegalArgumentException("Stage FILE read seal does not bind its original assignment");
        }
    }

    /** Creates the canonical read checksum, never an issuance, claim, or authorization. */
    public static Checksum checksum(TaskAdmissionSealRequest draft, UUID importId, String manifestSha256,
            String rowManifestSha256, String backendSha256, int expectedFiles, long maxReadBytes) {
        var sha256 = Sha256Digests.sha256();
        sha256.update("pangrova.stage-frozen-file-read.v1".getBytes(StandardCharsets.US_ASCII));
        sha256.update(ByteBuffer.allocate(16 + Integer.BYTES + Long.BYTES)
                .putLong(importId.getMostSignificantBits()).putLong(importId.getLeastSignificantBits())
                .putInt(expectedFiles).putLong(maxReadBytes).array());
        Sha256Digests.requireSha256(manifestSha256, "Stage source manifest");
        Sha256Digests.requireSha256(rowManifestSha256, "Stage row manifest");
        Sha256Digests.requireSha256(backendSha256, "Stage FILE storage scope");
        var hex = HexFormat.of();
        sha256.update(hex.parseHex(manifestSha256));
        sha256.update(hex.parseHex(rowManifestSha256));
        sha256.update(hex.parseHex(backendSha256));
        sha256.update(draft.toBuilder().clearCanonicalRequestChecksum().build().toByteArray());
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(sha256.digest())).build();
    }

    @Override public String toString() { return "Stage FILE read assignment[identity=REDACTED]"; }
}
