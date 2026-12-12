package org.pangrova.protocol.catalog;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionResult;

import java.util.Objects;
import java.util.Optional;

/** Private metadata-only mutation extension of the existing exact source publication authority. */
public interface SourceSchemaMutationAuthority {
    /**
     * One original issuance; a reopened request retains the same bytes and original Worker identity.
     * Only the transaction that newly persists the issuance returns a transient first-dispatch permit.
     * If that caller loses its original outcome, recovery can observe a joined result but never redispatch.
     */
    record Issued(SourcePublicationReservation reservation, SourcePrepareInvocation invocation,
            PrepareSchemaEvolutionRequest request, Optional<PrepareSchemaEvolutionResult> joined,
            boolean firstDispatch) {
        public Issued {
            Objects.requireNonNull(reservation);
            Objects.requireNonNull(invocation);
            Objects.requireNonNull(request);
            joined = Objects.requireNonNull(joined);
            if (firstDispatch && joined.isPresent()) {
                throw new IllegalArgumentException("Joined preparation cannot be dispatched again");
            }
        }

        /** A reopened or joined preparation never grants another physical submission. */
        public Issued(SourcePublicationReservation reservation, SourcePrepareInvocation invocation,
                PrepareSchemaEvolutionRequest request, Optional<PrepareSchemaEvolutionResult> joined) {
            this(reservation, invocation, request, joined, false);
        }
    }

    /** Reserve the original exact candidate and issue one bounded request before SDK execution. */
    Issued issueSchemaMutation(SourceSchemaEvolutionIntent intent, PrepareSchemaEvolutionRequest request,
            String workerEndpoint, byte[] authorizationScope);

    /** Recover only the original request and prior joined result; do not allocate a replacement. */
    Optional<Issued> reopenSchemaMutation(SourceSchemaEvolutionIntent intent);

    /** Retain original actual joined SDK bytes under the original issuance. */
    Issued joinSchemaMutation(SourceSchemaEvolutionIntent intent, Issued issued, PrepareSchemaEvolutionResult result);

    Optional<SourceMutationOutput.Recorded> inspectSchemaOutput(SourceSchemaEvolutionIntent intent, Issued issued,
            SourceMutationOutput output);

    /** Recover or reserve one of the two exact frozen outputs; no arbitrary target selection. */
    SourceMutationOutput.Recorded reserveSchemaOutput(SourceSchemaEvolutionIntent intent, Issued issued,
            SourceMutationOutput output);

    /** One durable START, before the physical PUT. */
    void startSchemaOutput(SourceSchemaEvolutionIntent intent, Issued issued, SourceMutationOutput output);

    /** Preserve the original provider acknowledgement, never infer a current version. */
    void acknowledgeSchemaOutput(SourceSchemaEvolutionIntent intent, Issued issued, SourceMutationOutput output,
            ExactObjectRevision revision);

    ExactObjectRevision acknowledgedSchemaOutput(SourceSchemaEvolutionIntent intent, Issued issued,
            SourceMutationOutput output);

    CatalogObjectMembership.ExactReceipt confirmSchemaOutput(SourceSchemaEvolutionIntent intent, Issued issued,
            SourceMutationOutput output, ExactObjectRevision revision, String observedSha256);

    /**
     * Atomically adopt a qualified independently observed candidate under the existing exact source head.
     * The proof must retain both original and successor provider receipts and the exact SDK operation.
     */
    SourceSnapshot adoptSchemaMutation(SourceSchemaEvolutionIntent intent, Issued issued,
            LanceSchemaEvolutionCandidateProof proof);
}
