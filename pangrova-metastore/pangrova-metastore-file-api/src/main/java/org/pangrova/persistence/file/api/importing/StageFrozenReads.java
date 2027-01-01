package org.pangrova.persistence.file.api.importing;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.FrozenStageFile;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.persistence.file.api.importing.StageImportStore.FrozenReadObservation;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.List;
import java.util.UUID;

/** One durably issued authenticated Worker read. This capability grants no child write or publication. */
@Experimental
public interface StageFrozenReads extends ExactStagePreparation {
    static StageFrozenReads reader(StageImportPublication publication) {
        if (publication instanceof StageFrozenReads reads) return reads;
        throw new IllegalStateException("Original frozen FILE read authority is not installed");
    }

    record Original(StageImportAccess.FrozenReadIssue issue, long timestampMs, String host, int httpPort,
            int copyTlsPort, String acceptanceSha256, String inventorySha256) {}

    void issueFrozenRead(UUID id, String manifestSha256, String rowManifestSha256, Original issuance,
            UserIdentity actor, ExecutionAnchor owner);

    /** Reconciles the current frozen roster with its distinct originally scheduled read. */
    List<FrozenStageFile> requireIssuedFrozenExactRoster(UUID id, String manifestSha256,
            StageImportAccess.FrozenReadIssue issue, UserIdentity identity, ExecutionAnchor anchor);

    /** Claims exactly one attempt for an already authenticated Worker and returns its frozen roster. */
    List<FrozenStageFile> claimIssuedFrozenExactRoster(UUID id, String manifestSha256,
            StageImportAccess.FrozenReadIssue issue, UserIdentity identity, ExecutionAnchor anchor);

    /** Lightweight per-range check of the original live claim; never rereads the whole receipt roster. */
    void requireLiveFrozenRead(UUID id, String manifestSha256, StageImportAccess.FrozenReadIssue issue,
            UserIdentity identity, ExecutionAnchor anchor);

    /** Retains only the joined read observation of the originally claimed task, not a write receipt. */
    void recordFrozenReadback(UUID id, String manifestSha256, StageImportAccess.FrozenReadIssue issue,
            long verifiedBytes, UserIdentity identity, ExecutionAnchor anchor);

    /** Records an authenticated original claim that stopped without opening a storage owner. */
    default void recordFrozenReadStoppedBeforeStorage(UUID id, String manifestSha256,
            StageImportAccess.FrozenReadIssue issue, UserIdentity identity, ExecutionAnchor anchor) {
        throw new IllegalStateException("Original frozen FILE stop receipt is not installed");
    }

    /** Records an authenticated originally claimed read that joined after opening storage but did not succeed. */
    default void recordFrozenReadStoppedAfterStorageJoined(UUID id, String manifestSha256,
            StageImportAccess.FrozenReadIssue issue, UserIdentity identity, ExecutionAnchor anchor) {
        throw new IllegalStateException("Original frozen FILE storage exit receipt is not installed");
    }

    /** Inspect only the unique original read after reauthorizing the frozen Stage; this is not a write permit. */
    FrozenReadObservation observeFrozenRead(UUID id, String manifestSha256, UserIdentity identity,
            ExecutionAnchor anchor);

    /** A frozen parent can retire only if no read was issued or the exact original result was joined. */
    default boolean frozenReadMayRelease(UUID id, String manifestSha256, UserIdentity identity,
            ExecutionAnchor anchor) {
        return !(observeFrozenRead(id, manifestSha256, identity, anchor) instanceof FrozenReadObservation.Pending);
    }

}
