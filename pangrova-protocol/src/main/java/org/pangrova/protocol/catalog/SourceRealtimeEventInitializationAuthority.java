package org.pangrova.protocol.catalog;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourceRealtimeEventInitializationIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence.Observation;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence.Observed;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence.Verified;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Issuance;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Request;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Response;

import java.util.Objects;
import java.util.Optional;

/** Private extension of the original catalog mutation owner for empty official MemWAL initialization. */
public interface SourceRealtimeEventInitializationAuthority {
    /** Confirm only an already issued exact command on the original registered Worker exchange. */
    void requireRealtimeInitializationProof(RealtimeEventInitializationEvidence.CommandProof proof);

    /** An accepted v2 must still have its original independently reopened, exact immutable receipt. */
    void requireAcceptedRealtimeInitialization(AcceptedSourceSnapshot reference, String executionId,
            String principal, byte[] authorizationScope);

    /** Reopen only the original empty CREATE or independently adopted initialized event table. */
    SourceSnapshot reopenRealtimeInitializationSource(SourceTableState selector, String executionId,
            String principal, byte[] authorizationScope);

    /** Actual independently retained transaction of the same accepted empty v1. */
    ExactReceipt realtimeOriginalTransaction(SourceRealtimeEventInitializationIntent intent);
    Issuance issueRealtimeInitialization(SourceRealtimeEventInitializationIntent intent, Request request,
            String endpoint, byte[] authorizationScope);
    Optional<Issuance> reopenRealtimeInitialization(SourceRealtimeEventInitializationIntent intent);
    Issuance joinRealtimeInitialization(SourceRealtimeEventInitializationIntent intent,
            Issuance issued, Response response);

    Optional<SourceMutationOutput.Recorded> inspectRealtimeOutput(SourceRealtimeEventInitializationIntent intent,
            Issuance original, SourceMutationOutput output);
    SourceMutationOutput.Recorded reserveRealtimeOutput(SourceRealtimeEventInitializationIntent intent,
            Issuance original, SourceMutationOutput output);
    void startRealtimeOutput(SourceRealtimeEventInitializationIntent intent, Issuance original,
            SourceMutationOutput output);
    void acknowledgeRealtimeOutput(SourceRealtimeEventInitializationIntent intent, Issuance original,
            SourceMutationOutput output, ExactObjectRevision revision);
    ExactObjectRevision acknowledgedRealtimeOutput(SourceRealtimeEventInitializationIntent intent,
            Issuance original, SourceMutationOutput output);
    ExactReceipt confirmRealtimeOutput(SourceRealtimeEventInitializationIntent intent, Issuance original,
            SourceMutationOutput output, ExactObjectRevision revision, String observedSha256);

    record ObservationIssued(Observation request, SourcePrepareInvocation invocation,
            Optional<Observed> joined, boolean firstDispatch) {
        public ObservationIssued {
            Objects.requireNonNull(request);
            Objects.requireNonNull(invocation);
            Objects.requireNonNull(joined);
            if (firstDispatch && joined.isPresent()) {
                throw new IllegalArgumentException("Joined realtime observation cannot be dispatched again");
            }
        }

        public ObservationIssued joined(Observed response) {
            response.requireOriginal(request);
            return new ObservationIssued(request, invocation, Optional.of(response), false);
        }
    }

    ObservationIssued issueRealtimeObservation(SourceRealtimeEventInitializationIntent intent, Issuance original,
            Verified verified, Observation observation, String endpoint);
    ObservationIssued joinRealtimeObservation(SourceRealtimeEventInitializationIntent intent, Issuance original,
            ObservationIssued observation, Observed response);
    SourceSnapshot adoptRealtimeInitialization(SourceRealtimeEventInitializationIntent intent,
            Issuance original, ObservationIssued observation);
}
