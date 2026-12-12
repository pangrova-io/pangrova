package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.ObserveRowDeletionRequest;
import org.pangrova.protocol.v2.ObserveRowDeletionResult;
import org.pangrova.protocol.v2.PrepareRowDeleteRequest;
import org.pangrova.protocol.v2.PrepareRowDeleteResult;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Optional;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;

/** Selected stable-row visibility observed from the original joined immutable SDK candidate. */
public final class NativeRowDeletionObservationCodec {
    private NativeRowDeletionObservationCodec() {}

    /** Bind only the exact original joined and verified mutation outputs. */
    public static ObserveRowDeletionRequest bind(SourcePublicationReservation reservation,
            PrepareRowDeleteRequest preparation, PrepareRowDeleteResult joined, ExactReceipt manifest,
            ExactReceipt transaction, ExecutionOwnerIdentity owner, long epoch, long deadline) {
        var manifestOutput = SourceMutationOutput.frozenRowDeletion(
                reservation, preparation, joined, SourceMutationOutputKind.MANIFEST).output();
        var txnOutput = SourceMutationOutput.frozenRowDeletion(
                reservation, preparation, joined, SourceMutationOutputKind.TRANSACTION).output();
        if (!manifestOutput.verified(manifest.revision(), manifest.sha256()).equals(manifest)
                || !txnOutput.verified(transaction.revision(), transaction.sha256()).equals(transaction)) {
            throw new IllegalArgumentException("Row observation differs from its original verified SDK outputs");
        }
        var request = ObserveRowDeletionRequest.newBuilder().setPreparation(preparation)
                .setJoinedResponseSha256(ProtocolChecksums.sha256(joined.toByteArray()))
                .setCandidateVersion(joined.getNewVersion()).setExecutionOwner(owner)
                .setControlEpoch(epoch).setDeadlineEpochMs(deadline)
                .setCandidateManifest(NativeDatasetReadReceiptCodec.encodeObject(manifestOutput.root(), manifest))
                .setCandidateTransaction(NativeDatasetReadReceiptCodec.encodeObject(txnOutput.root(), transaction))
                .build();
        requireRequest(request);
        return request;
    }

    /** Revalidate the exact original source and current observation lease. */
    public static AcceptedSourceSnapshot requireRequest(ObserveRowDeletionRequest request) {
        var preparation = request.getPreparation();
        var source = NativeDatasetMutationCodec.requireRequest(preparation);
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasPreparation()
                || !request.hasExecutionOwner() || !preparation.hasExecutionOwner()) {
            throw new IllegalArgumentException("Mutation observation requires its original and current owner");
        }
        NativeMutationObservationFacts.requireRequest(source, new NativeMutationObservationFacts.Request(
                preparation.getExecutionOwner(), request.getExecutionOwner(), request.getControlEpoch(),
                request.getDeadlineEpochMs(), request.getCandidateVersion(), request.getJoinedResponseSha256(),
                request.getCandidateManifest(), request.getCandidateTransaction(),
                preparation.getSource().getIntent()));
        return source;
    }

    private record Observed(LanceInlineRowDeletionProof.Observation base,
            LanceInlineRowDeletionProof.RowDeletion candidate) {}

    /** Validate the Worker response without granting any publication authority. */
    public static void requireResult(ObserveRowDeletionRequest request, ObserveRowDeletionResult result) {
        observe(request, result);
    }

    private static Observed observe(ObserveRowDeletionRequest request, ObserveRowDeletionResult result) {
        var source = requireRequest(request);
        var preparation = request.getPreparation();
        if (!result.getUnknownFields().asMap().isEmpty() || !result.getSdkJoined()
                || !result.getJoinedResponseSha256().equals(request.getJoinedResponseSha256())
                || !result.getBase().getManifest().equals(preparation.getSource().getExactReceipts().getManifest())
                || !result.getCandidate().getManifest().equals(request.getCandidateManifest())
                || !result.getTransaction().equals(request.getCandidateTransaction())) {
            throw new IllegalArgumentException("Row observation differs from original joined exact evidence");
        }
        var base = NativeMutationObservationFacts.manifest(source, result.getBase());
        var candidate = NativeMutationObservationFacts.manifest(source, result.getCandidate());
        LanceSchemaEvolutionCandidateProof.requireFieldTree(base.fields());
        LanceSchemaEvolutionCandidateProof.requireFieldTree(candidate.fields());
        requireVisibility(source, request, result, base, candidate);
        var baseMembers = NativeMutationObservationFacts.required(source, result.getBase());
        var candidateMembers = NativeMutationObservationFacts.required(source, result.getCandidate());
        var selected = NativeDatasetReadReceiptCodec.decodeSelection(
                preparation.getSource().getExactReceipts(), source, Optional.empty());
        var scope = new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(), source.datasetUri());
        var original = CatalogObjectMembership.verifyExact(scope, baseMembers.iterator(),
                selected.objects().iterator());
        if (original.objectCount(scope) != selected.completeDataObjects()
                || !original.digest(scope).equals(selected.completeMembershipSha256())) {
            throw new IllegalArgumentException("Observed deletion base differs from complete original closure");
        }
        var available = new HashMap<String, ExactReceipt>();
        selected.objects().forEach(receipt -> available.put(receipt.uri(), receipt));
        var retained = candidateMembers.stream().map(member -> {
            var receipt = available.get(member.uri());
            if (receipt == null) {
                throw new IllegalArgumentException("Inline deletion cannot introduce another physical member");
            }
            return receipt;
        }).toList();
        CatalogObjectMembership.verifyExact(scope, candidateMembers.iterator(), retained.iterator());
        return new Observed(new LanceInlineRowDeletionProof.Observation(base, baseMembers),
                new LanceInlineRowDeletionProof.RowDeletion(
                        new LanceInlineRowDeletionProof.Observation(candidate, candidateMembers),
                        NativeDatasetReadReceiptCodec.decodeObject(source.datasetUri(), result.getTransaction()),
                        result.getRemovedStableIdsList()));
    }

    private static void requireVisibility(AcceptedSourceSnapshot source, ObserveRowDeletionRequest request,
            ObserveRowDeletionResult result, LanceSchemaEvolutionCandidateProof.ManifestEvidence base,
            LanceSchemaEvolutionCandidateProof.ManifestEvidence candidate) {
        var removed = request.getPreparation().getStableRowIdsList().stream().sorted(Long::compareUnsigned).toList();
        if (base.version() != source.version() || candidate.version() != request.getCandidateVersion()
                || base.rows() < removed.size() || candidate.rows() != base.rows() - removed.size()
                || !removed.equals(result.getRemovedStableIdsList())
                || !base.schemaSha256().equals(HexFormat.of().formatHex(source.schemaSha256()))
                || !base.schemaSha256().equals(candidate.schemaSha256())
                || !base.fieldCodecSha256().equals(candidate.fieldCodecSha256())
                || !base.fields().equals(candidate.fields())) {
            throw new IllegalArgumentException("Observed deletion changed unrelated schema or stable visibility");
        }
    }

    /**
     * Exact original Native observation, qualified against the durable base. The private catalog
     * authority may persist the original observation and adopt only its independently observed members.
     */
    public static final class QualifiedObservation {
        private final ObserveRowDeletionRequest request;
        private final ObserveRowDeletionResult result;
        private final LanceInlineRowDeletionProof proof;

        private QualifiedObservation(ObserveRowDeletionRequest request, ObserveRowDeletionResult result,
                LanceInlineRowDeletionProof proof) {
            this.request = request;
            this.result = result;
            this.proof = proof;
        }

        public LanceInlineRowDeletionProof proof() { return proof; }
        public byte[] requestBytes() { return request.toByteArray(); }
        public byte[] responseBytes() { return result.toByteArray(); }
        public byte[] responseDigest() { return Sha256Digests.sha256().digest(responseBytes()); }
        public String ownerId() { return request.getExecutionOwner().getOwnerId(); }
        public String ownerIncarnation() { return request.getExecutionOwner().getOwnerIncarnation(); }
        public long fencingToken() { return request.getExecutionOwner().getFencingToken(); }
        public long deadlineEpochMs() { return request.getDeadlineEpochMs(); }

        /** Tie observation to the actual original preparation and joined immutable SDK response. */
        public void requireOriginal(SourceMutationEvidence.Issuance issued) {
            if (!Arrays.equals(request.getPreparation().toByteArray(), issued.request().bytes())
                    || !Arrays.equals(request.getJoinedResponseSha256().getDigest().toByteArray(),
                        issued.joined().orElseThrow().digest())
                    || !proof.reservation().fingerprint().equals(issued.reservation().fingerprint())) {
                throw new IllegalArgumentException("Row observation differs from original durable issuance");
            }
        }
    }

    /** Qualify only the original, actual Worker observation before entering the private catalog transaction. */
    public static QualifiedObservation qualify(SourceRowDeletionAuthority.Issued issued,
            ObserveRowDeletionRequest request, ObserveRowDeletionResult result, SourceExactClosureAuthority authority) {
        var proof = proof(issued.reservation(), issued.request(), issued.joined().orElseThrow(),
                request, result, authority);
        return new QualifiedObservation(request, result, proof);
    }

    /** Join the independent observation to the actual retained original request and catalog base seal. */
    public static LanceInlineRowDeletionProof proof(SourcePublicationReservation reservation,
            PrepareRowDeleteRequest preparation, PrepareRowDeleteResult joined, ObserveRowDeletionRequest request,
            ObserveRowDeletionResult result, SourceExactClosureAuthority authority) {
        if (!request.getPreparation().equals(preparation) || !request.getJoinedResponseSha256()
                .equals(ProtocolChecksums.sha256(joined.toByteArray()))) {
            throw new IllegalArgumentException("Row observation belongs to another original joined response");
        }
        var observed = observe(request, result);
        var closure = authority.acceptedExactClosure(reservation.baseSnapshot().orElseThrow()).orElseThrow();
        return LanceInlineRowDeletionProof.verify(reservation, preparation, joined, closure,
                observed.base(), observed.candidate());
    }
}
