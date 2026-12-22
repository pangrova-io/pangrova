package org.pangrova.protocol.catalog;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRowDeletionIntent;
import org.pangrova.protocol.v2.PrepareRowDeleteRequest;
import org.pangrova.protocol.v2.PrepareRowDeleteResult;

import java.util.Objects;
import java.util.Optional;

/** Private durable issuance of one ordinary protected selected-row deletion. */
public interface SourceRowDeletionAuthority {
    /** Reopening the original SDK request never gives another first-dispatch permit. */
    record Issued(SourcePublicationReservation reservation, SourcePrepareInvocation invocation,
            PrepareRowDeleteRequest request, Optional<PrepareRowDeleteResult> joined, boolean firstDispatch) {
        public Issued {
            Objects.requireNonNull(reservation);
            Objects.requireNonNull(invocation);
            Objects.requireNonNull(request);
            joined = Objects.requireNonNull(joined);
            if (firstDispatch && joined.isPresent()) {
                throw new IllegalArgumentException("Joined row deletion cannot be dispatched again");
            }
        }
    }

    /** Persist one original request only under the existing exact authorized write owner. */
    Issued issueRowDeletion(SourceRowDeletionIntent intent, PrepareRowDeleteRequest request,
            String workerEndpoint, byte[] authorizationScope);

    /** Reconstruct the same original request and outcome under the current owner. */
    Optional<Issued> reopenRowDeletion(SourceRowDeletionIntent intent);

    /**
     * Reopen only a selection already persisted by the original protected DELETE execution.
     * This is not a grant to select rows, generate a new intent, or dispatch preparation again.
     */
    default Optional<SourceRowDeletionIntent> reopenRowDeletionIntent(String executionId, SourceSnapshot base,
            String principal, byte[] originalAuthorizationScope) {
        return Optional.empty();
    }

    /** Retain the actual joined candidate bytes from the original invocation. */
    Issued joinRowDeletion(SourceRowDeletionIntent intent, Issued issued, PrepareRowDeleteResult result);

    Optional<SourceMutationOutput.Recorded> inspectRowOutput(SourceRowDeletionIntent intent, Issued issued,
            SourceMutationOutput output);
    SourceMutationOutput.Recorded reserveRowOutput(SourceRowDeletionIntent intent, Issued issued,
            SourceMutationOutput output);
    void startRowOutput(SourceRowDeletionIntent intent, Issued issued, SourceMutationOutput output);
    void acknowledgeRowOutput(SourceRowDeletionIntent intent, Issued issued, SourceMutationOutput output,
            ExactObjectRevision revision);
    ExactObjectRevision acknowledgedRowOutput(SourceRowDeletionIntent intent, Issued issued,
            SourceMutationOutput output);
    CatalogObjectMembership.ExactReceipt confirmRowOutput(SourceRowDeletionIntent intent, Issued issued,
            SourceMutationOutput output, ExactObjectRevision revision, String observedSha256);

    /** Private atomic accepted publication, only after independent SDK visibility and exact output readback. */
    SourceSnapshot adoptRowDeletion(SourceRowDeletionIntent intent, Issued issued,
            NativeRowDeletionObservationCodec.QualifiedObservation observation);
}
