package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;

import java.util.HexFormat;
import java.util.Objects;
import org.pangrova.protocol.catalog.enums.LanceBlobRetirementState;

/**
 * One reconciliation observation tied to the exact durable retirement receipt.
 * Cache closure is independent of SDK retirement; an unknown Worker response
 * is never positive closure evidence. This value does not grant execution authority.
 */
@Internal
public record LanceBlobRetirementProgress(String executionId, String fingerprint, String invocationId,
        String workerEndpoint, String requestSha256, String retirementSha256, LanceBlobRetirementState state,
        int attempts) {
    public LanceBlobRetirementProgress {
        Objects.requireNonNull(state);
        if (executionId == null || executionId.isBlank() || invocationId == null || invocationId.isBlank()
                || workerEndpoint == null || workerEndpoint.isBlank()
                || !Sha256Digests.isSha256Hex(fingerprint) || !Sha256Digests.isSha256Hex(requestSha256)
                || !Sha256Digests.isSha256Hex(retirementSha256) || attempts < 0
                || (state != LanceBlobRetirementState.UNRESOLVED && attempts == 0)) {
            throw new IllegalArgumentException("Incomplete original retirement reconciliation");
        }
    }

    /** Verifies the exact retained proof before reporting the separate cache state. */
    public static LanceBlobRetirementProgress observed(SourcePrepareInvocation invocation,
            byte[] retirement, LanceBlobRetirementState state, int attempts) {
        LanceBlobStageRetirement.verify(invocation, retirement);
        return new LanceBlobRetirementProgress(invocation.executionId(), invocation.fingerprint(),
                invocation.invocationId(), invocation.workerEndpoint(),
                HexFormat.of().formatHex(invocation.requestSha256()), Sha256Digests.sha256Hex(retirement),
                state, attempts);
    }

    public boolean replayCacheClosed() {
        return state == LanceBlobRetirementState.ACKNOWLEDGED || state == LanceBlobRetirementState.ABSENT;
    }
}
