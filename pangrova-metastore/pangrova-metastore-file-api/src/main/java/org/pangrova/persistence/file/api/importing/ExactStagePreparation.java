package org.pangrova.persistence.file.api.importing;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.FrozenStageFile;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.pangrova.persistence.file.api.importing.StageImportStore.FrozenExactIntent;
import org.pangrova.persistence.file.api.importing.StageImportStore.DisplacedVersion;

/** Private preparation and verified row freeze. Native submission requires the additional write authority. */
@Experimental
public interface ExactStagePreparation extends StageImportPublication {
    /** Select the unique displaced source under the original terminal job and a fresh execution grant. */
    UUID requireDisplacedCandidate(StageImportManifest manifest, String sourceSha256, UserIdentity actor,
            ExecutionAnchor owner);

    /** Reads original single-object evidence under the current Stage owner, never grants provider mutation. */
    default Optional<DisplacedVersion> inspectDisplacedVersion(UUID importId, String manifestSha256, UUID candidate,
            UserIdentity actor, ExecutionAnchor owner) {
        return Optional.empty();
    }

    /** Reserves only this original displaced version for the private retirement owner before provider I/O. */
    default boolean reserveDisplacedVersion(UUID importId, String manifestSha256, DisplacedVersion original,
            UserIdentity actor, ExecutionAnchor owner) {
        return false;
    }

    static ExactStagePreparation preparationOwner(StageImportPublication owner) {
        if (owner instanceof ExactStagePreparation exact) return exact;
        throw new IllegalStateException("An exact Stage preparation owner is required");
    }

    /** Private active single PUT channel; the existing current task and original issuance own all operations. */
    StageExactPublication.ActiveReceiver activeExactSingle(StageImportAccess.Request request, UserIdentity identity,
            ExecutionAnchor anchor);
    /** Private active multipart channel under the same current originally issued Stage task. */
    StageExactMultipartPublication.ActiveReceiver activeExactMultipart(StageImportAccess.Request request,
            UserIdentity identity, ExecutionAnchor anchor);
    /** Read-only positive exact selection under the current originally issued attempt, including joined replay. */
    Optional<StageExactPublication.Selection> exactSelection(StageImportAccess.Request request, UserIdentity identity,
            ExecutionAnchor anchor);
    /** Current private evidence resolver: only an actual closed joined exact result and its retained winner. */
    ManagedFileRevision requireJoinedExactFile(StageImportAccess.Request request, UserIdentity identity,
            ExecutionAnchor anchor);
    /** Positive joined exact sources after actual predecessor drain; incomplete work remains absent. */
    List<StageImportManifest.JoinedExactCopy> observeJoinedExactFiles(UUID id, String manifestSha256,
            UserIdentity identity, ExecutionAnchor anchor);
    /**
     * Current private row emission evidence for every immutable manifest source. Resolves original
     * joined selections under the current Stage owner, without retaining or reconstructing Worker tickets.
     * This is not accepted table membership, a child write permit, or a read grant.
     */
    List<StageImportManifest.JoinedExactCopy> requireJoinedExactFiles(UUID id, String manifestSha256,
            UserIdentity identity, ExecutionAnchor anchor);
    /** Freezes a private exact row intent in the original child authority; never admits the child. */
    FrozenExactIntent freezeExactIntent(UUID id, String manifestSha256, FrozenExactIntent intent,
            UserIdentity identity, ExecutionAnchor anchor);
    /**
     * Private selected FILE evidence from the frozen rows under the current Stage owner.
     * It confers neither Worker admission nor a storage credential or child write permit.
     */
    FrozenStageFile requireFrozenExactFile(UUID id, String manifestSha256, String sourceSha256,
            UserIdentity identity, ExecutionAnchor anchor);

    /** Returns the complete, manifest-ordered FILE selection; not a Worker admission. */
    List<FrozenStageFile> requireFrozenExactRoster(UUID id, String manifestSha256,
            UserIdentity identity, ExecutionAnchor anchor);

    /** Observe only an actual frozen exact intent; absent immutable binding is not completed work. */
    Optional<FrozenExactIntent> observeFrozenExactIntent(StageImportManifest manifest,
            UserIdentity identity, ExecutionAnchor anchor);
    /** Returns only the original frozen intent after current authority verifies its retained generation. */
    FrozenExactIntent requireFrozenExactIntent(UUID id, String manifestSha256,
            UserIdentity identity, ExecutionAnchor anchor);

    /** Returns only the original Stage manifest's durable terminal decision, without reopening file objects. */
    Optional<StageImportTerminal> observeFrozenWriteTerminal(StageImportManifest manifest,
            UserIdentity identity, ExecutionAnchor anchor);

    boolean frozenReadMayRelease(UUID id, String manifestSha256, UserIdentity identity, ExecutionAnchor anchor);
}
