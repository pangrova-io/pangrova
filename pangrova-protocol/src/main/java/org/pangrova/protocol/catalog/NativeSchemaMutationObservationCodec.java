package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.BaseObservation;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.CandidateObservation;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.Closure;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.ManifestEvidence;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.ObserveSchemaMutationRequest;
import org.pangrova.protocol.v2.ObserveSchemaMutationResult;

import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;

/** Bounded read-only mutation observations. Native supplies format-selected members; the catalog supplies receipts. */
public final class NativeSchemaMutationObservationCodec {

    private NativeSchemaMutationObservationCodec() {}

    /** Bind only exact already verified original outputs, not latest object metadata. */
    public static ObserveSchemaMutationRequest bind(SourceSchemaMutationAuthority.Issued issued,
            ExactReceipt manifest, ExactReceipt transaction, Optional<ExactReceipt> data,
            ExecutionOwnerIdentity owner, long epoch, long deadline) {
        var result = issued.joined().orElseThrow();
        var manifestOutput = SourceMutationOutput.expected(issued, SourceMutationOutputKind.MANIFEST);
        var txnOutput = SourceMutationOutput.expected(issued, SourceMutationOutputKind.TRANSACTION);
        if (!manifestOutput.verified(manifest.revision(), manifest.sha256()).equals(manifest)
                || !txnOutput.verified(transaction.revision(), transaction.sha256()).equals(transaction)) {
            throw new IllegalArgumentException("Observation differs from original verified SDK outputs");
        }
        var builder = ObserveSchemaMutationRequest.newBuilder().setPreparation(issued.request())
                .setJoinedResponseSha256(ProtocolChecksums.sha256(result.toByteArray()))
                .setCandidateVersion(result.getNewVersion()).setExecutionOwner(owner)
                .setControlEpoch(epoch).setDeadlineEpochMs(deadline)
                .setCandidateManifest(NativeDatasetReadReceiptCodec.encodeObject(manifestOutput.root(), manifest))
                .setCandidateTransaction(NativeDatasetReadReceiptCodec.encodeObject(txnOutput.root(), transaction));
        data.ifPresent(receipt -> {
            var output = SourceMutationOutput.expected(issued, SourceMutationOutputKind.DATA);
            if (!output.verified(receipt.revision(), receipt.sha256()).equals(receipt)) {
                throw new IllegalArgumentException("Rewrite observation differs from the joined DATA object");
            }
            builder.setCandidateData(NativeDatasetReadReceiptCodec.encodeObject(output.root(), receipt));
        });
        var request = builder.build();
        requireRequest(request);
        return request;
    }

    /** Verify the original typed mutation and exact independent read scope before Native admission. */
    public static AcceptedSourceSnapshot requireRequest(ObserveSchemaMutationRequest request) {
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
        if (preparation.hasChangeColumnType() != request.hasCandidateData()) {
            throw new IllegalArgumentException("Mutation output set differs from the original request");
        }
        if (request.hasCandidateData()) {
            var data = NativeDatasetReadReceiptCodec.decodeObject(source.datasetUri(), request.getCandidateData());
            data.toMembershipReceipt(new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(),
                    source.datasetUri()));
            if (!request.getCandidateData().getRelativePath().equals(
                    SourceMutationOutput.rewritePath(preparation.getSource().getIntent()))
                    || data.revision().sizeBytes() <= 0
                    || data.revision().sizeBytes() > NativeDatasetMutationCodec.MAX_REWRITE_BYTES) {
                throw new IllegalArgumentException("Invalid original rewrite path or size");
            }
        }
        return source;
    }

    private record Observed(ManifestEvidence base, ManifestEvidence candidate, ExactReceipt transaction,
            SourceSchemaEvolutionIntent.Change change, List<Required> baseMembers, List<Required> candidateMembers) {}

    /** Structural checks also run at Worker response admission; only catalog adoption can publish. */
    public static void requireResult(ObserveSchemaMutationRequest request, ObserveSchemaMutationResult result) {
        observe(request, result);
    }

    private static Observed observe(ObserveSchemaMutationRequest request, ObserveSchemaMutationResult result) {
        var source = requireRequest(request);
        var preparation = request.getPreparation();
        if (!result.getUnknownFields().asMap().isEmpty() || !result.getSdkJoined()
                || !result.getJoinedResponseSha256().equals(request.getJoinedResponseSha256())
                || !result.getBase().getManifest().equals(preparation.getSource().getExactReceipts().getManifest())
                || !result.getCandidate().getManifest().equals(request.getCandidateManifest())
                || !result.getTransaction().equals(request.getCandidateTransaction())) {
            throw new IllegalArgumentException("Observation differs from original joined exact evidence");
        }
        var base = NativeMutationObservationFacts.manifest(source, result.getBase());
        var candidate = NativeMutationObservationFacts.manifest(source, result.getCandidate());
        if (base.version() != source.version() || candidate.version() != request.getCandidateVersion()
                || base.rows() != candidate.rows()
                || !base.schemaSha256().equals(HexFormat.of().formatHex(source.schemaSha256()))
                || !base.fieldCodecSha256().equals(candidate.fieldCodecSha256())) {
            throw new IllegalArgumentException("Observed manifest version, rows or schema differs");
        }
        var change = observedChange(preparation, result, base, candidate);
        var baseMembers = NativeMutationObservationFacts.required(source, result.getBase());
        var candidateMembers = NativeMutationObservationFacts.required(source, result.getCandidate());
        var selected = original(source, request);
        var scope = new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(), source.datasetUri());
        var membership = CatalogObjectMembership.verifyExact(scope, baseMembers.iterator(),
                selected.objects().iterator());
        if (!membership.digest(scope).equals(selected.completeMembershipSha256())) {
            throw new IllegalArgumentException("Observed schema dependencies differ from accepted closure");
        }
        var replacement = CatalogObjectMembership.verifyExact(scope, candidateMembers.iterator(),
                candidateReceipts(source, request, selected).iterator());
        if (request.hasCandidateData()) {
            if (base.rows() < 1 || base.rows() > preparation.getSource().getPhysicalRowBudget()
                    || membership.objectCount(scope) != 1 || replacement.objectCount(scope) != 1
                    || baseMembers.get(0).uri().equals(candidateMembers.get(0).uri())) {
                throw new IllegalArgumentException("Rewrite requires a new single-file dependency");
            }
        } else if (!replacement.digest(scope).equals(selected.completeMembershipSha256())) {
            throw new IllegalArgumentException("Metadata-only schema change altered the accepted closure");
        }
        return new Observed(base, candidate,
                NativeDatasetReadReceiptCodec.decodeObject(source.datasetUri(), result.getTransaction()), change,
                baseMembers, candidateMembers);
    }

    private static List<ExactReceipt> candidateReceipts(AcceptedSourceSnapshot source,
            ObserveSchemaMutationRequest request, NativeDatasetReadReceiptCodec.SelectedReadReceipts selected) {
        return request.hasCandidateData()
                ? List.of(NativeDatasetReadReceiptCodec.decodeObject(source.datasetUri(), request.getCandidateData()))
                : selected.objects();
    }

    private static SourceSchemaEvolutionIntent.Change observedChange(
            org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest original, ObserveSchemaMutationResult result,
            ManifestEvidence base, ManifestEvidence candidate) {
        if (original.hasRenameField() && result.hasRenameField()
                && original.getRenameField().equals(result.getRenameField())) {
            var field = result.getRenameField();
            var change = new SourceSchemaEvolutionIntent.RenameColumn(
                    field.getFieldId(), field.getSourceName(), field.getTargetName());
            LanceSchemaEvolutionCandidateProof.requireRenameLineage(change, base.fields(), candidate.fields());
            return change;
        }
        if (original.hasDropField() && result.hasDropField()
                && original.getDropField().equals(result.getDropField())) {
            var field = result.getDropField();
            var change = new SourceSchemaEvolutionIntent.DropColumn(field.getFieldId(), field.getSourceName());
            LanceSchemaEvolutionCandidateProof.requireDropLineage(change, base.fields(), candidate.fields());
            return change;
        }
        if (original.hasChangeColumnType() && result.hasChangeColumnType()
                && original.getChangeColumnType().equals(result.getChangeColumnType())) {
            var change = NativeDatasetMutationCodec.typeChange(original);
            LanceSchemaEvolutionCandidateProof.requireRewriteLineage(change, base.fields(), candidate.fields());
            return change;
        }
        if (original.hasAddNullableField() && result.hasAddNullableField()
                && original.getAddNullableField().equals(result.getAddNullableField())) {
            var change = NativeDatasetMutationCodec.nullableChange(original);
            LanceSchemaEvolutionCandidateProof.requireNullableAdditionLineage(
                    change, base.fields(), candidate.fields());
            return change;
        }
        throw new IllegalArgumentException("Native transaction differs from original typed mutation");
    }

    private static NativeDatasetReadReceiptCodec.SelectedReadReceipts original(AcceptedSourceSnapshot source,
            ObserveSchemaMutationRequest request) {
        return NativeDatasetReadReceiptCodec.decodeSelection(
                request.getPreparation().getSource().getExactReceipts(), source, Optional.empty());
    }

    /** Reconcile the independent Native observations with the actual existing exact base closure. */
    public static LanceSchemaEvolutionCandidateProof proof(SourceSchemaEvolutionIntent intent,
            SourceSchemaMutationAuthority.Issued issued, ObserveSchemaMutationRequest request,
            ObserveSchemaMutationResult result, SourceExactClosureAuthority authority) {
        if (!request.getPreparation().equals(issued.request())
                || !request.getJoinedResponseSha256().equals(
                        ProtocolChecksums.sha256(issued.joined().orElseThrow().toByteArray()))) {
            throw new IllegalArgumentException("Observation belongs to another durable original response");
        }
        if (request.hasCandidateData()) {
            var expected = SourceMutationOutput.expected(issued, SourceMutationOutputKind.DATA);
            var data = NativeDatasetReadReceiptCodec.decodeObject(expected.root(), request.getCandidateData());
            if (!expected.verified(data.revision(), data.sha256()).equals(data)) {
                throw new IllegalArgumentException("Observed DATA differs from the original joined operation");
            }
        }
        var observed = observe(request, result);
        var source = requireRequest(request);
        var selected = original(source, request);
        var closure = authority.acceptedExactClosure(intent.base().reference()).orElseThrow();
        if (!closure.publication().equals(SourceRetentionIdentity.from(source))
                || !closure.manifest().equals(selected.manifest())
                || !closure.dataMembershipSha256().equals(selected.completeMembershipSha256())
                || closure.dataObjects() != selected.completeDataObjects()) {
            throw new IllegalArgumentException("Observation differs from original catalog accepted closure");
        }
        return LanceSchemaEvolutionCandidateProof.verify(intent, issued.reservation(),
                new BaseObservation(observed.base(), closure,
                        new Closure(observed.baseMembers().iterator(), selected.objects().iterator())),
                new CandidateObservation(observed.candidate(), observed.transaction(), observed.change(),
                        new Closure(observed.candidateMembers().iterator(),
                                candidateReceipts(source, request, selected).iterator())));
    }
}
