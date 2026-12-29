package org.pangrova.persistence.file.api.importing;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.FrozenStageFile;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** Durable Stage manifest, exact Worker copy admissions and accepted table-snapshot association. */
@Experimental
public interface StageImportStore {
    /** Select the unique displaced source under the original terminal job and a fresh execution grant. */
    UUID requireDisplacedCandidate(StageImportManifest manifest, String sourceSha256, UserIdentity actor,
            ExecutionAnchor owner);

    /** Seals an immutable exact source manifest or reconciles the identical prior one. */
    State seal(StageImportManifest manifest, UserIdentity identity, ExecutionAnchor anchor);
    /** Reads only the exact manifest with renewed current authority. */
    State read(UUID id, String manifestSha256, UserIdentity identity, ExecutionAnchor anchor);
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

    record DisplacedVersion(UUID candidate, UUID retainedWinner, ExactObjectRevision revision, String contentSha256) {
        public DisplacedVersion {
            Objects.requireNonNull(candidate);
            Objects.requireNonNull(retainedWinner);
            Objects.requireNonNull(revision);
            Sha256Digests.requireSha256(contentSha256, "displaced Stage object SHA-256");
            if (candidate.equals(retainedWinner)) {
                throw new IllegalArgumentException("The retained Stage winner is not a displaced object");
            }
        }
    }

    /** Issues a single exact Worker copy admission. */
    StageImportAccess.Ticket issue(UUID id, String manifestSha256, String sourceSha256,
            StageImportAccess.Attempt attempt, UserIdentity identity, ExecutionAnchor anchor);
    /** Redeems the private bearer once under the admitted owner. */
    StageImportAccess.Redemption redeem(StageImportAccess.Request request, UserIdentity identity,
            ExecutionAnchor anchor);
    /** Re-authorizes an already redeemed exact attempt without issuing another source capability. */
    State current(StageImportAccess.Request request, UserIdentity identity, ExecutionAnchor anchor);
    /** Holds the content identity before managed object publication. */
    StageImportManifest.CopyReceipt prepare(StageImportAccess.Request request, StageImportManifest.CopyReceipt receipt,
            UserIdentity identity, ExecutionAnchor anchor);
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
    /** Observe only an actual frozen exact intent; absent immutable binding is not completed work. */
    Optional<FrozenExactIntent> observeFrozenExactIntent(StageImportManifest manifest,
            UserIdentity identity, ExecutionAnchor anchor);
    /** Returns only the original frozen intent after current authority verifies its retained generation. */
    FrozenExactIntent requireFrozenExactIntent(UUID id, String manifestSha256,
            UserIdentity identity, ExecutionAnchor anchor);

    /** Revalidates the original frozen write at its exact current table base, without authorizing its submission. */
    FrozenExactIntent requireCurrentFrozenWrite(UUID id, String manifestSha256,
            UserIdentity identity, ExecutionAnchor anchor);

    /** Freezes the qualified write target once in the original Stage job; does not submit or publish the child. */
    FrozenNativeClaim claimFrozenNativeWrite(UUID id, String manifestSha256, FrozenNativeClaim claim,
            UserIdentity identity, ExecutionAnchor anchor);

    /** Reads the original private child claim under current Stage ownership without advancing it. */
    Optional<FrozenNativeClaim> observeFrozenNativeClaim(UUID id, String manifestSha256,
            UserIdentity identity, ExecutionAnchor anchor);

    /** Revalidates an already issued, non-cancelled child against its original exact table base and read proof. */
    FrozenExactIntent requireStartedFrozenWrite(UUID id, String manifestSha256, UserIdentity identity,
            ExecutionAnchor anchor);

    /** Returns only the original Stage manifest's durable terminal decision, without reopening file objects. */
    Optional<StageImportTerminal> observeFrozenWriteTerminal(StageImportManifest manifest,
            UserIdentity identity, ExecutionAnchor anchor);

    /** Observes a frozen child's exact durable commit, without publishing the Stage or releasing its FILE holds. */
    Optional<SnapshotPublication> observeCommittedFrozenWrite(UUID id, String manifestSha256,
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

    /** Current, exact, durable evidence; absence and uncertainty are deliberately different. */
    sealed interface FrozenReadObservation {
        record Absent() implements FrozenReadObservation {}

        record Pending(UUID issued, String workerId) implements FrozenReadObservation {}

        record StoppedBeforeStorage(UUID issued, String workerId) implements FrozenReadObservation {}

        record StoppedAfterStorageJoined(UUID issued, String workerId) implements FrozenReadObservation {}

        record Joined(UUID issued, String workerId, long bytes, String rowManifestSha256)
                implements FrozenReadObservation {}
    }

    record FrozenExactIntent(StageWriteIntent write, StageImportRows.FrozenExactRows rows) {
        public FrozenExactIntent {
            Objects.requireNonNull(write);
            Objects.requireNonNull(rows);
            if (write.expectedRows() != rows.locators().size()) {
                throw new IllegalArgumentException("Exact Stage intent differs from frozen row count");
            }
        }
    }

    /** Records actual managed readback and governed FILE mint proof. */
    StageImportManifest.VerifiedCopy verify(StageImportAccess.Request request, StageImportManifest.VerifiedCopy receipt,
            UserIdentity identity, ExecutionAnchor anchor);
    /** Acknowledges exact incomplete managed upload authority before any part enters storage. */
    void openMultipart(StageImportAccess.Request request, ManagedBlobStorage.MultipartHandle handle,
            UserIdentity identity, ExecutionAnchor anchor);
    /** Records actual provider resolution; a later admitted owner may settle only a drained predecessor. */
    void resolveMultipart(StageImportAccess.Request request, ManagedBlobStorage.MultipartResolution resolution,
            UserIdentity identity, ExecutionAnchor anchor);
    record PendingMultipart(String sourceSha256, ManagedBlobStorage.MultipartHandle handle) {}

    /** Lists retained exact incomplete transfer handles, never infers absence from elapsed time. */
    List<PendingMultipart> pendingMultipart(UUID id, String manifestSha256,
            UserIdentity identity, ExecutionAnchor anchor);

    /** Joins the exact Worker result, or confirms its actual unsuccessful exit. */
    void join(StageImportAccess.Request request, byte[] canonicalResult, boolean succeeded,
            UserIdentity identity, ExecutionAnchor anchor);
    /** Lists open attempts for exact predecessor reconciliation by the current execution owner. */
    List<StageImportAccess.Attempt> openAttempts(UUID id, String manifestSha256,
            UserIdentity identity, ExecutionAnchor anchor);
    /** Reads the exact original open attempt's immutable issuance under the current recovery owner. */
    StageImportAccess.PredecessorIssuance predecessorIssuance(UUID id, String manifestSha256,
            StageImportAccess.Attempt predecessor, UserIdentity identity, ExecutionAnchor anchor);

    /** Closes an old attempt only with actual Worker exit evidence under the same or a newer durable owner. */
    void closePredecessor(UUID id, String manifestSha256, StageImportAccess.Attempt predecessor,
            byte[] canonicalDrain, UserIdentity identity, ExecutionAnchor anchor);
    /** Freezes the exact trusted row-emission and child query identity before dispatch. */
    State bindWrite(UUID id, String manifestSha256, StageWriteIntent binding, UserIdentity identity,
            ExecutionAnchor anchor);
    /** Associates exact accepted physical snapshot evidence and retains its content roots. */
    State publish(UUID id, String manifestSha256, SnapshotPublication publication,
            UserIdentity identity, ExecutionAnchor anchor);
    /** Joins exact source publication and independently matched immutable FILE rows before releasing the child hold. */
    State publishFrozenWrite(UUID id, String manifestSha256, SnapshotPublication publication,
            UserIdentity identity, ExecutionAnchor anchor);

    /** Establishes an unpublished terminal barrier only after actual owner drain. */
    State abort(UUID id, String manifestSha256, UserIdentity identity, ExecutionAnchor anchor);

    /** Exact independently enrolled writer, qualified release and completed original read bound to one child. */
    record FrozenNativeClaim(String childExecutionId, UUID readIssuanceId, String rowManifestSha256,
            String physicalProjectionSha256, String qualificationSha256, String workerId,
            UUID workerAdmissionDomainId, UUID workerIncarnationId, String workerInventorySha256) {
        private static final int MAX_JOURNAL_WORKER_ID_LENGTH = 64;

        public FrozenNativeClaim {
            Objects.requireNonNull(readIssuanceId);
            Objects.requireNonNull(workerAdmissionDomainId);
            Objects.requireNonNull(workerIncarnationId);
            if (childExecutionId == null || !UUID.fromString(childExecutionId).toString().equals(childExecutionId)
                    || workerId == null || workerId.isBlank() || workerId.length() > MAX_JOURNAL_WORKER_ID_LENGTH
                    || !Sha256Digests.isSha256Hex(rowManifestSha256)
                    || !Sha256Digests.isSha256Hex(physicalProjectionSha256)
                    || !Sha256Digests.isSha256Hex(qualificationSha256)
                    || !Sha256Digests.isSha256Hex(workerInventorySha256)) {
                throw new IllegalArgumentException("Invalid frozen Stage Native claim");
            }
        }
    }

    record StageWriteIntent(String childExecutionId, String destinationTableId, String catalogName, String schemaName,
                        String tableName, String fileColumn, String physicalTableId, String catalogIncarnation,
                        long catalogRevision,
                        long baseVersion, String rowManifestSha256, String sqlSha256, int expectedRows) {
        public StageWriteIntent {
            for (String value : List.of(childExecutionId, destinationTableId, catalogName, schemaName, tableName,
                    fileColumn, physicalTableId, catalogIncarnation)) {
                if (value.isBlank()) throw new IllegalArgumentException("Incomplete Stage write binding");
            }
            if (catalogRevision <= 0 || baseVersion < 0 || expectedRows <= 0
                    || !Sha256Digests.isSha256Hex(rowManifestSha256) || !Sha256Digests.isSha256Hex(sqlSha256)) {
                throw new IllegalArgumentException("Invalid Stage write binding");
            }
        }
    }

    record SnapshotPublication(String tableId, long snapshotVersion, String commitFingerprint,
                               String manifestSha256, String snapshotManifestSha256) {
        public SnapshotPublication {
            if (tableId == null || tableId.isBlank() || snapshotVersion <= 0
                    || !Sha256Digests.isSha256Hex(commitFingerprint)
                    || !Sha256Digests.isSha256Hex(manifestSha256)
                    || !Sha256Digests.isSha256Hex(snapshotManifestSha256)) {
                throw new IllegalArgumentException("Stage publication requires exact accepted snapshot identity");
            }
        }
    }

    record State(StageImportManifest manifest, List<StageImportManifest.CopyReceipt> prepared,
                 List<StageImportManifest.VerifiedCopy> verified, Set<String> joinedSources,
                 Optional<StageWriteIntent> writeBinding, Optional<SnapshotPublication> published, boolean aborted) {
        public State {
            Objects.requireNonNull(manifest);
            prepared = List.copyOf(prepared);
            verified = List.copyOf(verified);
            joinedSources = Set.copyOf(joinedSources);
            Objects.requireNonNull(writeBinding);
            Objects.requireNonNull(published);
            if (aborted && published.isPresent()) throw new IllegalStateException("Aborted import cannot publish");
        }
    }
}
