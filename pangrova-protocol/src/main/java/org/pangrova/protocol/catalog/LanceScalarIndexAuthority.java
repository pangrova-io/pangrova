package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceScalarIndexCandidate.Output;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence.Observe;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence.Observed;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence.Prepared;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence.Request;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.security.MessageDigest;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Private original source publication authority for the first official exact BTree cohort. */
@Internal
public interface LanceScalarIndexAuthority extends LanceSourceDefinitions.BtreeInvalidation {

    /** Issuance is durable before dispatch; an already issued unknown result is not resubmitted. */
    record Issued(Request request, SourcePrepareInvocation invocation, Optional<Prepared> joined,
            boolean firstDispatch) {
        public Issued {
            Objects.requireNonNull(joined);
            var reservation = request.reservation();
            if (!reservation.executionId().equals(invocation.executionId())
                    || !reservation.fingerprint().equals(invocation.fingerprint())
                    || invocation.pageIndex() != 0 || !invocation.afterPath().isEmpty()
                    || !MessageDigest.isEqual(request.digest(), invocation.requestSha256())
                    || joined.filter(value -> !MessageDigest.isEqual(value.request().digest(), request.digest()))
                            .isPresent()
                    || (firstDispatch && joined.isPresent())) {
                throw new IllegalArgumentException("Index producer differs from its original issuance");
            }
        }
    }

    /** One of the bounded actual candidate files, reserved on the existing physical ledger. */
    record Slot(UUID id, Output output) {
        public Slot {
            Objects.requireNonNull(id);
            Objects.requireNonNull(output);
        }
    }

    record Recorded(Slot slot, CatalogWriteObjectState state, Optional<ExactObjectRevision> revision) {
        public Recorded {
            Objects.requireNonNull(revision);
            switch (state) {
                case RESERVED, STARTED -> {
                    if (revision.isPresent()) throw new IllegalArgumentException("Unacknowledged index output");
                }
                case ACKNOWLEDGED, VERIFIED -> {
                    var exact = revision.orElseThrow();
                    if (!slot.output().target().acknowledged(exact.versionId()).equals(exact)) {
                        throw new IllegalArgumentException("Index receipt differs from its original slot");
                    }
                }
                default -> throw new IllegalArgumentException("Unqualified original index slot");
            }
        }
    }

    /** The original observation has its own independently joined V194 receipt. */
    record ObservationIssued(Observe request, SourcePrepareInvocation invocation, Optional<Observed> joined,
            boolean firstDispatch) {
        public ObservationIssued {
            Objects.requireNonNull(joined);
            var reservation = request.prepared().request().reservation();
            if (!reservation.executionId().equals(invocation.executionId())
                    || !reservation.fingerprint().equals(invocation.fingerprint())
                    || invocation.pageIndex() != 1
                    || !reservation.manifestRelativePath().equals(invocation.afterPath())
                    || !MessageDigest.isEqual(request.digest(), invocation.requestSha256())
                    || joined.filter(value -> !MessageDigest.isEqual(value.original().digest(), request.digest()))
                            .isPresent()
                    || (firstDispatch && joined.isPresent())) {
                throw new IllegalArgumentException("Index observation differs from its original issuance");
            }
        }
    }

    /** Read-only confirmation from the original enrolled command owner. */
    void requireIndexCommandProof(LanceScalarIndexCommandProof proof);
    void requireIndexSchemaProof(LanceScalarIndexCommandProof.Schema proof);

    Issued issueIndex(Request request, String endpoint, byte[] authorizationScope);
    Optional<Issued> reopenIndex(LanceScalarIndexProposal proposal);

    /** Do not use today's preferred read/write profile to overwrite a recorded issuance. */
    default Optional<Issued> reopenIssuedIndex(LanceScalarIndexProposal proposal) {
        return reopenIndex(proposal);
    }
    Issued joinIndex(Issued issued, Prepared actual);

    /** Reserve every actual bounded output before its one physical submission. */
    List<Recorded> reserveIndexOutputs(Issued issued);
    void startIndexOutput(Issued issued, Slot slot);
    void acknowledgeIndexOutput(Issued issued, Slot slot, ExactObjectRevision exact);
    ExactReceipt confirmIndexOutput(Issued issued, Slot slot, ExactObjectRevision exact, String observedSha256);
    List<ExactReceipt> verifiedIndexOutputs(Issued issued);

    ObservationIssued issueIndexObservation(Issued issued, Observe request, String endpoint);
    Optional<ObservationIssued> reopenIndexObservation(Issued issued);
    ObservationIssued joinIndexObservation(Issued issued, ObservationIssued observation, Observed actual);

    /** This returns only the original independently observed, atomically accepted snapshot. */
    SourceSnapshot adoptIndex(Issued issued, ObservationIssued observation);
}
