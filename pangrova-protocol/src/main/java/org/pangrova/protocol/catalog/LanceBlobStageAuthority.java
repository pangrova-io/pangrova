package org.pangrova.protocol.catalog;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.v2.LanceBlobStageInputRequest;

import java.util.Objects;
import java.util.Optional;

/**
 * Private, source-owned lifecycle for one original managed Blob CREATE. The original
 * inventory and provider versions survive Coordinator recovery. This is not a public
 * write capability, an accepted snapshot or permission to retire the live SDK stage.
 */
public interface LanceBlobStageAuthority {
    record StageGrant(SourcePrepareInvocation invocation, LanceBlobStageEvidence.Expected expected,
            boolean firstDispatch) {
        public StageGrant {
            Objects.requireNonNull(invocation);
            Objects.requireNonNull(expected);
        }
    }

    /** One original sealed SDK member, with an immutable provider receipt only after ACK. */
    record Member(int ordinal, CatalogObjectMembership.ExactReceipt receipt) {
        public Member {
            if (ordinal < 0) throw new IllegalArgumentException("Invalid staged member ordinal");
            Objects.requireNonNull(receipt);
        }
    }

    /** Reopens the exact elected, versioned input cohort for canonical stage dispatch. */
    LanceBlobStageInputRequest originalBlobInputRequest(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected);

    StageGrant issueBlobStage(SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected expected,
            String workerEndpoint, byte[] requestSha256);

    Optional<StageGrant> reopenBlobStage(SourcePublicationReservation reservation);

    /** Store the exact original response and allocate every sealed member before any member PUT. */
    LanceBlobStageEvidence observeBlobStage(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] originalResponse);

    Optional<LanceBlobStageEvidence> reopenBlobInventory(SourcePublicationReservation reservation);

    /** Record the original single START; callers never retry an uncertain PUT using a new grant. */
    void startBlobMember(SourcePublicationReservation reservation, int ordinal);

    void acknowledgeBlobMember(SourcePublicationReservation reservation, int ordinal, ExactObjectRevision revision);

    Optional<ExactObjectRevision> acknowledgedBlobMember(SourcePublicationReservation reservation, int ordinal);

    Member confirmBlobMember(SourcePublicationReservation reservation, int ordinal, ExactObjectRevision revision,
            String observedSha256);

    /** A bounded complete set, including the immutable transaction receipt; not publication proof. */
    LanceBlobStageEvidence.StageReceipts verifiedBlobStage(SourcePublicationReservation reservation);
}
