package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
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

    /** Retain the actual joined candidate bytes from the original invocation. */
    Issued joinRowDeletion(SourceRowDeletionIntent intent, Issued issued, PrepareRowDeleteResult result);
}
