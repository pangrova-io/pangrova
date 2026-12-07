package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.BaseObservation;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.CandidateObservation;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.Closure;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.FieldEvidence;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.ManifestEvidence;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceObservedMutationManifest;
import org.pangrova.protocol.v2.ObserveSchemaMutationRequest;
import org.pangrova.protocol.v2.ObserveSchemaMutationResult;

import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

/** Bounded read-only mutation observations. Native supplies format-selected members; the catalog supplies receipts. */
public final class NativeSchemaMutationObservationCodec {
    private static final int MAX_FIELDS = 4096;

    private NativeSchemaMutationObservationCodec() {}

    /** Bind only exact already verified original outputs, not latest object metadata. */
    public static ObserveSchemaMutationRequest bind(SourceSchemaMutationAuthority.Issued issued,
            ExactReceipt manifest, ExactReceipt transaction, ExecutionOwnerIdentity owner, long epoch, long deadline) {
        var result = issued.joined().orElseThrow();
        var manifestOutput = SourceMutationOutput.expected(issued, SourceMutationOutput.Kind.MANIFEST);
        var txnOutput = SourceMutationOutput.expected(issued, SourceMutationOutput.Kind.TRANSACTION);
        if (!manifestOutput.verified(manifest.revision(), manifest.sha256()).equals(manifest)
                || !txnOutput.verified(transaction.revision(), transaction.sha256()).equals(transaction)) {
            throw new IllegalArgumentException("Observation differs from original verified SDK outputs");
        }
        var request = ObserveSchemaMutationRequest.newBuilder().setPreparation(issued.request())
                .setJoinedResponseSha256(ProtocolChecksums.sha256(result.toByteArray()))
                .setCandidateVersion(result.getNewVersion()).setExecutionOwner(owner)
                .setControlEpoch(epoch).setDeadlineEpochMs(deadline)
                .setCandidateManifest(NativeDatasetReadReceiptCodec.encodeObject(manifestOutput.root(), manifest))
                .setCandidateTransaction(NativeDatasetReadReceiptCodec.encodeObject(txnOutput.root(), transaction))
                .build();
        requireRequest(request);
        return request;
    }

    /** Verify the original typed mutation and exact independent read scope before Native admission. */
    public static AcceptedSourceSnapshot requireRequest(ObserveSchemaMutationRequest request) {
        var preparation = request.getPreparation();
        var source = NativeDatasetMutationCodec.requireRequest(preparation);
        var owner = request.getExecutionOwner();
        var previous = preparation.getExecutionOwner();
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasPreparation() || !request.hasExecutionOwner()
                || !preparation.hasExecutionOwner() || previous.getFencingToken() <= 0
                || previous.getOwnerId().isBlank() || previous.getOwnerIncarnation().isBlank()
                || owner.getFencingToken() <= 0 || owner.getOwnerId().isBlank() || owner.getOwnerIncarnation().isBlank()
                || owner.getFencingToken() < previous.getFencingToken()
                || (owner.getFencingToken() == previous.getFencingToken() && !owner.equals(previous))
                || request.getControlEpoch() <= 0 || request.getDeadlineEpochMs() <= 0
                || request.getCandidateVersion() != Math.addExact(source.version(), 1)) {
            throw new IllegalArgumentException("Invalid current observation ownership or version");
        }
        NativeDatasetReadReceiptCodec.digest(request.getJoinedResponseSha256());
        String root = source.datasetUri();
        var scope = new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(), root);
        var manifest = NativeDatasetReadReceiptCodec.decodeObject(root, request.getCandidateManifest());
        var transaction = NativeDatasetReadReceiptCodec.decodeObject(root, request.getCandidateTransaction());
        var intent = preparation.getSource().getIntent();
        var manifestPath = "_pangrova/prepared/" + intent.getPublicationIntentId() + ".manifest";
        var txnPath = "_transactions/" + source.version() + "-" + intent.getTransactionUuid() + ".txn";
        if (!manifest.uri().equals(root + "/" + manifestPath)
                || !transaction.uri().equals(root + "/" + txnPath)
                || manifest.revision().sizeBytes() <= 0 || transaction.revision().sizeBytes() <= 0
                || manifest.revision().sizeBytes() > NativeDatasetMutationCodec.MAX_CANDIDATE_BYTES
                || transaction.revision().sizeBytes() > NativeDatasetMutationCodec.MAX_CANDIDATE_BYTES
                || manifest.revision().sizeBytes() + transaction.revision().sizeBytes()
                    > NativeDatasetMutationCodec.MAX_CANDIDATE_BYTES
                || manifest.sha256().equals(HexFormat.of().formatHex(source.manifestSha256()))) {
            throw new IllegalArgumentException("Observation does not identify the bounded frozen candidate");
        }
        manifest.toMembershipReceipt(scope);
        transaction.toMembershipReceipt(scope);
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
        var base = manifest(source, result.getBase());
        var candidate = manifest(source, result.getCandidate());
        if (base.version() != source.version() || candidate.version() != request.getCandidateVersion()
                || base.rows() != candidate.rows()
                || !base.schemaSha256().equals(HexFormat.of().formatHex(source.schemaSha256()))
                || !base.fieldCodecSha256().equals(candidate.fieldCodecSha256())) {
            throw new IllegalArgumentException("Observed manifest version, rows or schema differs");
        }
        var change = observedChange(preparation, result, base, candidate);
        var baseMembers = required(source, result.getBase());
        var candidateMembers = required(source, result.getCandidate());
        var selected = original(source, request);
        var scope = new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(), source.datasetUri());
        for (var members : List.of(baseMembers, candidateMembers)) {
            var membership = CatalogObjectMembership.verifyExact(scope, members.iterator(),
                    selected.objects().iterator());
            if (!membership.digest(scope).equals(selected.completeMembershipSha256())) {
                throw new IllegalArgumentException("Observed schema dependencies differ from accepted closure");
            }
        }
        return new Observed(base, candidate,
                NativeDatasetReadReceiptCodec.decodeObject(source.datasetUri(), result.getTransaction()), change,
                baseMembers, candidateMembers);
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
        throw new IllegalArgumentException("Native transaction differs from original typed mutation");
    }

    private static ManifestEvidence manifest(AcceptedSourceSnapshot source, LanceObservedMutationManifest wire) {
        if (!wire.getUnknownFields().asMap().isEmpty() || wire.getFieldsCount() == 0
                || wire.getFieldsCount() > MAX_FIELDS || wire.getRows() < 0) {
            throw new IllegalArgumentException("Invalid observed manifest field or row bounds");
        }
        var fields = wire.getFieldsList().stream().map(field -> {
            if (!field.getUnknownFields().asMap().isEmpty()) {
                throw new IllegalArgumentException("Unknown observed field identity");
            }
            return new FieldEvidence(field.getFieldId(), field.getParentFieldId(), field.getName(),
                    NativeDatasetReadReceiptCodec.digest(field.getSemanticSha256()));
        }).toList();
        return new ManifestEvidence(wire.getVersion(), wire.getRows(),
                NativeDatasetReadReceiptCodec.digest(wire.getSchemaSha256()),
                NativeDatasetReadReceiptCodec.decodeObject(source.datasetUri(), wire.getManifest()),
                NativeDatasetReadReceiptCodec.digest(wire.getFieldCodecSha256()), fields);
    }

    private static List<Required> required(AcceptedSourceSnapshot source, LanceObservedMutationManifest wire) {
        if (wire.getMembersCount() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
            throw new IllegalArgumentException("Observed closure exceeds original bounded mutation cohort");
        }
        return wire.getMembersList().stream().map(member -> {
            if (!member.getUnknownFields().asMap().isEmpty()) {
                throw new IllegalArgumentException("Unknown observed manifest member");
            }
            AcceptedSourceSnapshot.requireRelativePath(member.getRelativePath());
            return new Required(source.datasetUri() + "/" + member.getRelativePath(), member.getBytes());
        }).toList();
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
                        new Closure(observed.candidateMembers().iterator(), selected.objects().iterator())));
    }
}
