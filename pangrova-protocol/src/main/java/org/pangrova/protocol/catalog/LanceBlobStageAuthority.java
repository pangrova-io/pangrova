package org.pangrova.protocol.catalog;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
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
    }

    /** Reopens the exact elected, versioned input cohort for canonical stage dispatch. */
    LanceOriginalInputCohort.InputRequest originalBlobInputRequest(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected);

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
