package org.pangrova.persistence.file.api.importing;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.FrozenStageFile;
import org.pangrova.file.api.importing.StageImportManifest;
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
    /** Seals an immutable exact source manifest or reconciles the identical prior one. */
    State seal(StageImportManifest manifest, UserIdentity identity, ExecutionAnchor anchor);
    /** Reads only the exact manifest with renewed current authority. */
    State read(UUID id, String manifestSha256, UserIdentity identity, ExecutionAnchor anchor);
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
    /** Closes an old attempt only with actual Worker exit evidence under the same or a newer durable owner. */
    void closePredecessor(UUID id, String manifestSha256, StageImportAccess.Attempt predecessor,
            byte[] canonicalDrain, UserIdentity identity, ExecutionAnchor anchor);
    /** Freezes the exact trusted row-emission and child query identity before dispatch. */
    State bindWrite(UUID id, String manifestSha256, StageWriteIntent binding, UserIdentity identity,
            ExecutionAnchor anchor);
    /** Associates exact accepted physical snapshot evidence and retains its content roots. */
    State publish(UUID id, String manifestSha256, SnapshotPublication publication,
            UserIdentity identity, ExecutionAnchor anchor);
    /** Establishes an unpublished terminal barrier only after actual owner drain. */
    State abort(UUID id, String manifestSha256, UserIdentity identity, ExecutionAnchor anchor);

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
