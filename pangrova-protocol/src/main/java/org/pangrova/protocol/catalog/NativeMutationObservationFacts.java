package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.FieldEvidence;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.ManifestEvidence;
import org.pangrova.protocol.v2.LanceObservedMutationManifest;
import org.pangrova.protocol.v2.LanceMutationIntent;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.Checksum;

import java.util.List;
import java.util.HexFormat;

/** Format-neutral decoding of the observed exact Native mutation manifest facts. */
final class NativeMutationObservationFacts {
    private static final int MAX_FIELDS = 4096;

    private NativeMutationObservationFacts() {}

    record Request(ExecutionOwnerIdentity previous, ExecutionOwnerIdentity owner, long epoch,
            long deadline, long candidateVersion, Checksum joinedResponseSha256,
            LanceReadObjectReceipt candidateManifest, LanceReadObjectReceipt candidateTransaction,
            LanceMutationIntent intent) {}

    static void requireRequest(AcceptedSourceSnapshot source, Request facts) {
        requireOwner(source, facts);
        requireCarrierFacts(source, facts);
    }

    private static void requireOwner(AcceptedSourceSnapshot source, Request facts) {
        var owner = facts.owner();
        var previous = facts.previous();
        if (previous.getFencingToken() <= 0
                || previous.getOwnerId().isBlank() || previous.getOwnerIncarnation().isBlank()
                || owner.getFencingToken() <= 0 || owner.getOwnerId().isBlank() || owner.getOwnerIncarnation().isBlank()
                || owner.getFencingToken() < previous.getFencingToken()
                || (owner.getFencingToken() == previous.getFencingToken() && !owner.equals(previous))
                || facts.epoch() <= 0 || facts.deadline() <= 0
                || facts.candidateVersion() != Math.addExact(source.version(), 1)) {
            throw new IllegalArgumentException("Invalid current observation ownership or version");
        }
    }

    private static void requireCarrierFacts(AcceptedSourceSnapshot source, Request facts) {
        NativeDatasetReadReceiptCodec.digest(facts.joinedResponseSha256());
        String root = source.datasetUri();
        var scope = new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(), root);
        var manifest = NativeDatasetReadReceiptCodec.decodeObject(root, facts.candidateManifest());
        var transaction = NativeDatasetReadReceiptCodec.decodeObject(root, facts.candidateTransaction());
        var intent = facts.intent();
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
    }

    static ManifestEvidence manifest(AcceptedSourceSnapshot source, LanceObservedMutationManifest wire) {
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

    static List<Required> required(AcceptedSourceSnapshot source, LanceObservedMutationManifest wire) {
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

}
