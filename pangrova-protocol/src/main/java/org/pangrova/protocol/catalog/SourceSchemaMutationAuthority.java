package org.pangrova.protocol.catalog;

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
    /** One original issuance; a reopened request retains the same bytes and original Worker identity. */
    record Issued(SourcePublicationReservation reservation, SourcePrepareInvocation invocation,
            PrepareSchemaEvolutionRequest request, Optional<PrepareSchemaEvolutionResult> joined) {
        public Issued {
            Objects.requireNonNull(reservation);
            Objects.requireNonNull(invocation);
            Objects.requireNonNull(request);
            joined = Objects.requireNonNull(joined);
        }
    }

    /** Reserve the original exact candidate and issue one bounded request before SDK execution. */
    Issued issueSchemaMutation(SourceSchemaEvolutionIntent intent, PrepareSchemaEvolutionRequest request,
            String workerEndpoint, byte[] authorizationScope);

    /** Recover only the original request and prior joined result; do not allocate a replacement. */
    Optional<Issued> reopenSchemaMutation(SourceSchemaEvolutionIntent intent);

    /** Retain original actual joined SDK bytes under the original issuance. */
    Issued joinSchemaMutation(SourceSchemaEvolutionIntent intent, Issued issued, PrepareSchemaEvolutionResult result);

    /**
     * Atomically adopt a qualified independently observed candidate under the existing exact source head.
     * The proof must retain both original and successor provider receipts and the exact SDK operation.
     */
    SourceSnapshot adoptSchemaMutation(SourceSchemaEvolutionIntent intent, Issued issued,
            LanceSchemaEvolutionCandidateProof proof);
}
