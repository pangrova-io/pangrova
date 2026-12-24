package org.pangrova.protocol.catalog;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import java.util.List;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.util.Objects;
import java.util.Optional;

/**
 * Private, source-owned lifecycle for one original managed Blob CREATE or same-source APPEND. The original
 * inventory and provider versions survive Coordinator recovery. This is not a public
 * write capability, an accepted snapshot or permission to retire the live SDK stage.
 */
public interface LanceBlobStageAuthority extends LanceSourceDefinitions.Blob {
    /** Private CREATE metadata only, with its original actual Connector allocation. */
    default void createInitialOssBlobDefinition(org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope,
            org.pangrova.connector.api.metadata.SourceTableState table,
            org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation original) {
        throw new UnsupportedOperationException("Original private OSS Blob definition is unavailable");
    }

    /** Reopen only the admitted target's current version-zero definition; no accepted source read right. */
    default Optional<org.pangrova.connector.api.metadata.SourceTableState> loadInitialOssBlobDefinition(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope) {
        throw new UnsupportedOperationException("Original private OSS Blob definition lookup is unavailable");
    }

    /** Reopen and pin only the current original accepted OSS Blob APPEND parent. */
    default org.pangrova.connector.api.metadata.SourceSnapshot pinOriginalOssBlobMedia(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope,
            org.pangrova.connector.api.metadata.SourceRetentionIdentity identity) {
        throw new UnsupportedOperationException("No original OSS Blob held-source owner");
    }

    /** Pin a read-only window and select its single field from the same sealed publication. */
    default LanceBlobStageEvidence.AcceptedField pinOriginalOssBlobWindow(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope,
            org.pangrova.connector.api.metadata.SourceRetentionIdentity identity) {
        throw new UnsupportedOperationException("No qualified OSS Blob window authority");
    }

    default org.pangrova.connector.api.metadata.SourceSnapshot validateOriginalOssBlobMedia(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope,
            org.pangrova.connector.api.metadata.SourceRetentionIdentity identity,
            org.pangrova.connector.api.index.SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("No original OSS Blob held-source owner");
    }

    /** Original same-source private APPEND metadata, only its exact current accepted Blob parent. */
    default Optional<org.pangrova.connector.api.metadata.SourceSnapshot> loadOriginalOssBlobAppendDefinition(
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope) {
        return Optional.empty();
    }

    /** Read the SDK-authored field only under the selected publication's actual pin. */
    default LanceBlobStageEvidence.AcceptedField retainedBlobField(
            org.pangrova.connector.api.metadata.SourceTableKey key,
            org.pangrova.connector.api.index.SnapshotPinOwner owner,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot source) {
        throw new UnsupportedOperationException("No retained Blob inventory");
    }

    record StageGrant(SourcePrepareInvocation invocation, LanceBlobStageEvidence.Expected expected,
            boolean firstDispatch) {
        public StageGrant {
            Objects.requireNonNull(invocation);
            Objects.requireNonNull(expected);
        }
    }

    /** A distinct one-shot original observer in the existing source invocation journal. */
    record ObserverGrant(SourcePrepareInvocation invocation, boolean firstDispatch) {
        public ObserverGrant { Objects.requireNonNull(invocation); }
    }

    /** One original sealed SDK member, with an immutable provider receipt only after ACK. */
    record Member(int ordinal, CatalogObjectMembership.ExactReceipt receipt) {
        public Member {
            if (ordinal < 0) throw new IllegalArgumentException("Invalid staged member ordinal");
            Objects.requireNonNull(receipt);
        }
    }

    /** An original member's durable progress, distinct from a new PUT allocation. */
    record Progress(int ordinal, CatalogWriteObjectState state, Optional<ExactObjectRevision> acknowledged) {
        public Progress {
            Objects.requireNonNull(state);
            Objects.requireNonNull(acknowledged);
            if (ordinal < 0 || acknowledged.isPresent() != (state == CatalogWriteObjectState.ACKNOWLEDGED
                    || state == CatalogWriteObjectState.VERIFIED)) {
                throw new IllegalArgumentException("Invalid original staged member progress");
            }
        }
    }

    /** Durable joined candidate observation, distinct from the eventual accepted source head. */
    record ObservedCandidate(LanceBlobStageEvidence.Candidate candidate, String observerEndpoint,
            LanceBlobCandidateObserveResult observation) {
        private static final int MAX_ENDPOINT_LENGTH = 2048;

        public ObservedCandidate {
            Objects.requireNonNull(candidate);
            Objects.requireNonNull(observation);
            if (observerEndpoint == null || observerEndpoint.isBlank()
                    || observerEndpoint.length() > MAX_ENDPOINT_LENGTH) {
                throw new IllegalArgumentException("Invalid original Blob candidate observer");
            }
        }

        public long rows() { return observation.getRows(); }

        public byte[] selectionSha256() { return observation.getSelectionSha256().toByteArray(); }

        public byte[] observationSha256() { return Sha256Digests.sha256().digest(observation.toByteArray()); }

        public boolean hasOriginalObserver() { return observation.hasOriginalObserver(); }

        public void requireStoredObserver(SourcePrepareInvocation observer) {
            LanceBlobCandidateCodec.requireStoredObserver(observer, observation);
        }

        public void requireObserverCall(LanceBlobCandidateCodec.OriginalObserverCall call,
                SourcePrepareInvocation observer) {
            LanceBlobCandidateCodec.requireResult(call.issue(observer), observation);
        }
    }

    /** Reopens the exact elected, versioned input cohort for canonical stage dispatch. */
    LanceOriginalInputCohort.InputRequest originalBlobInputRequest(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected);

    /** Original durable closure profile; absence/legacy does not activate the extent candidate. */
    default int originalClosureEnrollment(SourcePublicationReservation reservation) {
        return 0;
    }

    /** Controlled original owner must explicitly enroll before the normal producer sees profile two. */
    default void enrollOriginalExtentConversion(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected) {
        throw new UnsupportedOperationException("Original Blob extent enrollment is unavailable");
    }

    /** Separate explicit original CREATE enrollment, never an APPEND conversion. */
    default void enrollOriginalExtentCreation(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected) {
        throw new UnsupportedOperationException("Original Blob extent CREATE enrollment is unavailable");
    }

    /** The original elected request and its explicit CREATE or retained APPEND origin. */
    record ExtentInput(LanceOriginalInputCohort.InputRequest request, LanceBlobExtentStageSeal.Origin origin) {
        public ExtentInput {
            Objects.requireNonNull(request);
            Objects.requireNonNull(origin);
            var wire = request.wireRequest();
            if (wire.getClosureProfileValue() != 2 || !wire.hasAllocation()
                    || (wire.getAllocation().hasRetainedMedia() && wire.getAllocation().hasRetainedFile())
                    || ((wire.getAllocation().hasRetainedFile() || wire.getAllocation().hasRetainedMedia())
                            && (wire.getRows() != 1 || wire.getWinnersCount() != 1
                                    || wire.getAppendBase().getClosureProfileValue() != 2))
                    || (origin instanceof LanceBlobExtentStageSeal.Genesis creation
                            ? !wire.hasCreateReservation() || wire.hasAppendBase()
                                    || wire.getAllocation().hasRetainedFile()
                                    || wire.getAllocation().hasRetainedMedia()
                                    || !wire.getCreateReservation().equals(creation.reservation())
                                    || !request.datasetUri().equals(creation.datasetUri())
                                    || !wire.getAllocation().getDatasetSchemaFenceSha256().getDigest()
                                            .equals(creation.physicalSchema())
                            : !wire.hasAppendBase() || wire.hasCreateReservation())) {
                throw new IllegalArgumentException("Extent input requires its exact original CREATE or APPEND");
            }
        }

        /** Recheck the original pre-validated APPEND's typed accepted parent inside the catalog transaction. */
        public void requireOriginalAppendBase() {
            var base = request.wireRequest().getAppendBase();
            if (base.getClosureProfileValue() != 2 || !base.hasExtentRoot() || !base.hasExtentPack()) {
                throw new IllegalStateException("Original extent append witness requires a typed accepted parent");
            }
        }

        /** Check the root of the same typed APPEND allocation after the original retained parent lookup. */
        public void requireOriginalAppendParent(AcceptedSourceClosure closure) {
            requireOriginalAppendBase();
            if (!closure.extentPack().root().equals(request.wireRequest().getAppendBase().getExtentRoot())) {
                throw new IllegalStateException("Original extent append witness differs from actual accepted root");
            }
        }
    }

    /** The original durable prefix and, if present, the one exact terminal inventory. Not a publication grant. */
    record ExtentPrefix(LanceBlobExtentStageSeal.Initial initial,
            List<CatalogObjectMembership.ExactReceipt> verified,
            Optional<LanceBlobExtentStageSeal.Inventory> terminal) {
        public ExtentPrefix {
            Objects.requireNonNull(initial);
            verified = List.copyOf(verified);
            Objects.requireNonNull(terminal);
        }
    }

    /** Explicit private profile only; existing production callers remain legacy. */
    default ExtentInput originalExtentBlobInputRequest(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected) {
        throw new UnsupportedOperationException("Original Blob extent authority is unavailable");
    }

    /** Private typed parent witness under the existing PREPARING write reservation, not a Query read pin. */
    default SourceExactClosureAuthority.ExtentReadSnapshot originalExtentAppendParent(
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant) {
        throw new UnsupportedOperationException("Original extent append parent witness is unavailable");
    }

    /** Resolve bounded exact selected tail receipts only through their original accepted member owner. */
    default SourceExactClosureAuthority.ExtentSelectedMembers selectOriginalExtentAppendMembers(
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant,
            List<LanceBlobMemberProofVerifier.MemberProof> proofs) {
        throw new UnsupportedOperationException("Original extent append member witness is unavailable");
    }

    /** Resolve an authenticated prior pack link within the same original write owner. */
    default SourceExactClosureAuthority.ExtentAncestor resolveOriginalExtentAppendAncestor(
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant,
            SourceExactClosureAuthority.ExtentAncestorRequest request) {
        throw new UnsupportedOperationException("Original extent append ancestor witness is unavailable");
    }

    default StageGrant issueExtentBlobStage(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected, String workerEndpoint, byte[] requestSha256) {
        throw new UnsupportedOperationException("Original Blob extent authority is unavailable");
    }

    default Optional<StageGrant> reopenExtentBlobStage(SourcePublicationReservation reservation) {
        throw new UnsupportedOperationException("Original Blob extent authority is unavailable");
    }

    default LanceBlobExtentStageSeal.Initial observeExtentBlobInitial(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] originalResponse) {
        throw new UnsupportedOperationException("Original Blob extent authority is unavailable");
    }

    default Optional<LanceBlobExtentStageSeal.Inventory> reopenExtentBlobInventory(
            SourcePublicationReservation reservation) {
        throw new UnsupportedOperationException("Original Blob extent authority is unavailable");
    }

    default ExtentPrefix verifiedExtentBlobPrefix(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation) {
        throw new UnsupportedOperationException("Original Blob extent authority is unavailable");
    }

    default LanceBlobExtentStageSeal.Inventory finalizeExtentBlobStage(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] originalResponse) {
        throw new UnsupportedOperationException("Original Blob extent authority is unavailable");
    }

    default byte[] retireExtentBlobStage(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] originalRetirement) {
        throw new UnsupportedOperationException("Original Blob extent retirement is unavailable");
    }

    default Optional<byte[]> reopenExtentBlobRetirement(SourcePublicationReservation reservation) {
        throw new UnsupportedOperationException("Original Blob extent retirement is unavailable");
    }

    default LanceBlobCandidateCodec.OriginalSelection originalExtentCandidateSelection(
            SourcePublicationReservation reservation) {
        throw new UnsupportedOperationException("Original Blob extent observer is unavailable");
    }

    default ObserverGrant issueExtentBlobCandidateObserver(SourcePublicationReservation reservation,
            LanceBlobCandidateCodec.OriginalObserverCall call, String endpoint) {
        throw new UnsupportedOperationException("Original Blob extent observer is unavailable");
    }

    default Optional<ObserverGrant> reopenExtentBlobCandidateObserver(SourcePublicationReservation reservation) {
        throw new UnsupportedOperationException("Original Blob extent observer is unavailable");
    }

    default LanceBlobCandidateCodec.ExtentObservation observeExtentBlobCandidate(
            SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, LanceBlobCandidateCodec.OriginalObserverCall call, byte[] response) {
        throw new UnsupportedOperationException("Original Blob extent observer is unavailable");
    }

    default Optional<LanceBlobCandidateCodec.ExtentObservation> reopenExtentBlobCandidate(
            SourcePublicationReservation reservation) {
        throw new UnsupportedOperationException("Original Blob extent observer is unavailable");
    }

    default PreparedSourcePublication prepareExtentBlobPublication(SourcePublicationReservation reservation) {
        throw new UnsupportedOperationException("Original Blob extent publication is unavailable");
    }

    StageGrant issueBlobStage(SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected expected,
            String workerEndpoint, byte[] requestSha256);

    Optional<StageGrant> reopenBlobStage(SourcePublicationReservation reservation);

    /** Store the exact original response and allocate every sealed member before any member PUT. */
    LanceBlobStageEvidence observeBlobStage(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] originalResponse);

    Optional<LanceBlobStageEvidence> reopenBlobInventory(SourcePublicationReservation reservation);

    /** Reopen the original slot; STARTED without an ACK cannot be issued again. */
    Progress reopenBlobMember(SourcePublicationReservation reservation, int ordinal);

    /** Record the original single START; callers never retry an uncertain PUT using a new grant. */
    void startBlobMember(SourcePublicationReservation reservation, int ordinal);

    void acknowledgeBlobMember(SourcePublicationReservation reservation, int ordinal, ExactObjectRevision revision);

    Optional<ExactObjectRevision> acknowledgedBlobMember(SourcePublicationReservation reservation, int ordinal);

    Member confirmBlobMember(SourcePublicationReservation reservation, int ordinal, ExactObjectRevision revision,
            String observedSha256);

    /** A bounded complete set, including the immutable transaction receipt; not publication proof. */
    LanceBlobStageEvidence.StageReceipts verifiedBlobStage(SourcePublicationReservation reservation);

    /** Persist the successful original Worker retirement only after the entire verified member closure. */
    byte[] retireBlobStage(SourcePublicationReservation reservation, SourcePrepareInvocation invocation,
            byte[] originalRetirement);

    /** Reopen the exact durable retirement, not a newly observed absence. */
    Optional<byte[]> reopenBlobRetirement(SourcePublicationReservation reservation);
    /** Issue exactly one independent observation only after original stage retirement. */
    ObserverGrant issueBlobCandidateObserver(SourcePublicationReservation reservation,
            LanceBlobCandidateCodec.OriginalObserverCall original, String workerEndpoint);

    /** An issued but unconfirmed observer is not permission to dispatch it again. */
    Optional<ObserverGrant> reopenBlobCandidateObserver(SourcePublicationReservation reservation);

    /** Preserve one actual independently joined response of the exact original candidate. */
    ObservedCandidate observeBlobCandidate(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, LanceBlobCandidateCodec.OriginalObserverCall original,
            byte[] originalObservation);

    /** Reopen original candidate evidence without rerunning a completed SDK observation. */
    Optional<ObservedCandidate> reopenBlobCandidate(SourcePublicationReservation reservation);

    /** Prepare the original joined candidate in the existing source publication transaction.
     * No new producer or public capability is admitted; ordinary catalog CAS remains authoritative. */
    PreparedSourcePublication prepareBlobPublication(SourcePublicationReservation reservation);

}
