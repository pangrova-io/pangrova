package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceMutationIntent;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceMutationCandidate;
import org.pangrova.protocol.v2.ObserveRealtimeEventInitializationRequest;
import org.pangrova.protocol.v2.ObserveRealtimeEventInitializationResult;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationRequest;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationResult;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

/** Typed original empty event-store initialization facts, not a publication or an allocation. */
public final class NativeRealtimeEventInitializationCodec {
    private NativeRealtimeEventInitializationCodec() {}

    /** Construct a typed request from the original retained data closure and final CREATE receipt. */
    public static PrepareRealtimeEventInitializationRequest prepare(AcceptedSourceSnapshot snapshot,
            CatalogExecutionBinding catalog, SecurityContext security, SourceExactClosureAuthority sources,
            ExactReceipt transaction, LanceMutationIntent intent, String executionId, ExecutionOwnerIdentity owner,
            long epoch, long deadline, String workerId, WorkerExecutionIdentity worker) {
        return prepare(snapshot, catalog, security, NativeDatasetMutationCodec.bind(snapshot, catalog, sources, intent),
                transaction, executionId, owner, epoch, deadline, workerId, worker);
    }

    /** The original empty CREATE has no data members. The two confirmed metadata objects remain mandatory. */
    public static PrepareRealtimeEventInitializationRequest prepareEmpty(AcceptedSourceSnapshot snapshot,
            CatalogExecutionBinding catalog, SecurityContext security, RealtimeEventInitializationEvidence.Verified pair,
            LanceMutationIntent intent, String executionId, ExecutionOwnerIdentity owner,
            long epoch, long deadline, String workerId, WorkerExecutionIdentity worker) {
        var scope = new CatalogObjectMembership.Scope(snapshot.exactRevisionScopeSha256(), snapshot.datasetUri());
        var members = CatalogObjectMembership.verifyExact(scope, java.util.Collections.emptyIterator(),
                java.util.Collections.emptyIterator());
        var closure = new AcceptedSourceClosure(
                org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(snapshot),
                pair.manifest(), 0, members.digest(scope));
        var source = NativeDatasetMutationCodec.bind(snapshot, catalog, closure, java.util.List.of(), intent);
        return prepare(snapshot, catalog, security, source, pair.transaction(), executionId, owner,
                epoch, deadline, workerId, worker);
    }

    private static PrepareRealtimeEventInitializationRequest prepare(AcceptedSourceSnapshot snapshot,
            CatalogExecutionBinding catalog, SecurityContext security, org.pangrova.protocol.v2.LanceMutationSource source,
            ExactReceipt transaction, String executionId, ExecutionOwnerIdentity owner,
            long epoch, long deadline, String workerId, WorkerExecutionIdentity worker) {
        var request = PrepareRealtimeEventInitializationRequest.newBuilder().setCatalog(catalog).setSecurity(security)
                .setSource(source)
                .setBaseTransaction(NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(), transaction))
                .setExecutionId(executionId).setExecutionOwner(owner).setControlEpoch(epoch)
                .setDeadlineEpochMs(deadline)
                .setStageBytes(NativeDatasetMutationCodec.MAX_METADATA_BYTES)
                .setTargetWorkerId(workerId).setTargetWorker(worker).build();
        requireRequest(request);
        return request;
    }

    /** Validate the exact original bounded empty CREATE request. */
    public static AcceptedSourceSnapshot requireRequest(PrepareRealtimeEventInitializationRequest request) {
        var source = NativeDatasetMutationCodec.requireSource(request.getSource(), request.getCatalog());
        var receipts = request.getSource().getExactReceipts();
        var transaction = NativeDatasetReadReceiptCodec.decodeObject(source.datasetUri(), request.getBaseTransaction());
        var originalPath = request.getBaseTransaction().getRelativePath();
        var owner = request.getExecutionOwner();
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasBaseTransaction()
                || source.version() != 1 || receipts.getCompleteDataObjects() != 0
                || receipts.getObjectsCount() != 0 || request.getExecutionId().isBlank()
                || !source.tenant().equals(request.getSecurity().getTenantId())
                || request.getSecurity().getPrincipal().isBlank() || owner.getOwnerId().isBlank()
                || owner.getOwnerIncarnation().isBlank() || owner.getFencingToken() <= 0
                || request.getControlEpoch() <= 0 || request.getDeadlineEpochMs() <= 0
                || !validTarget(request.getTargetWorkerId(), request.getTargetWorker())
                || !originalPath.matches("_transactions/0-[0-9a-f]{8}-[0-9a-f]{4}-"
                        + "[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\\.txn")
                || !transaction.revision().scopeSha256().equals(source.exactRevisionScopeSha256())
                || request.getStageBytes() < request.getSource().getMetadataBudgetBytes()
                || request.getStageBytes() > NativeDatasetMutationCodec.MAX_METADATA_BYTES
                || source.manifestSize() + transaction.revision().sizeBytes() >= request.getStageBytes()) {
            throw new IllegalArgumentException(
                    "Realtime initialization requires its exact bounded original empty CREATE");
        }
        return source;
    }

    /** Validate the joined, bounded official SDK two-object candidate. */
    public static LanceMutationCandidate requireCandidate(PrepareRealtimeEventInitializationRequest request,
            PrepareRealtimeEventInitializationResult result) {
        requireRequest(request);
        var candidate = result.getCandidate();
        NativeDatasetMutationCodec.requireCandidate(request.getSource(), candidate, result.getNewVersion(),
                result.getSdkJoined(), result.getTransactionBytes());
        if (!result.getUnknownFields().asMap().isEmpty() || result.getNewVersion() != 2
                || !result.getManifestSha256().equals(candidate.getSourceManifestSha256())
                || result.getEventStoreIncarnation().isBlank() || result.getEventStoreIncarnation().length() > 1024
                || !candidate.getTransactionRelativePath().equals(
                        "_transactions/1-" + request.getSource().getIntent().getTransactionUuid() + ".txn")) {
            throw new IllegalArgumentException("Realtime initialization lacks its joined official SDK metadata");
        }
        return candidate;
    }

    /** Bind exactly the already verified original two slots to one independent observation. */
    public static ObserveRealtimeEventInitializationRequest observe(SourcePublicationReservation reservation,
            PrepareRealtimeEventInitializationRequest preparation, PrepareRealtimeEventInitializationResult joined,
            ExactReceipt manifest, ExactReceipt transaction, ExecutionOwnerIdentity owner, long epoch, long deadline,
            String targetWorkerId, WorkerExecutionIdentity targetWorker) {
        var manifestSlot = SourceMutationOutput.frozenRealtimeInitialization(
                reservation, preparation, joined, SourceMutationOutputKind.MANIFEST).output();
        var transactionSlot = SourceMutationOutput.frozenRealtimeInitialization(
                reservation, preparation, joined, SourceMutationOutputKind.TRANSACTION).output();
        if (!manifestSlot.verified(manifest.revision(), manifest.sha256()).equals(manifest)
                || !transactionSlot.verified(transaction.revision(), transaction.sha256()).equals(transaction)) {
            throw new IllegalArgumentException(
                    "Independent initialization observation differs from its original slots");
        }
        var root = reservation.base().datasetUri();
        var request = ObserveRealtimeEventInitializationRequest.newBuilder().setPreparation(preparation)
                .setJoinedResponseSha256(ProtocolChecksums.sha256(joined.toByteArray()))
                .setCandidateManifest(NativeDatasetReadReceiptCodec.encodeObject(root, manifest))
                .setCandidateTransaction(NativeDatasetReadReceiptCodec.encodeObject(root, transaction))
                .setEventStoreIncarnation(joined.getEventStoreIncarnation()).setExecutionOwner(owner)
                .setControlEpoch(epoch).setDeadlineEpochMs(deadline)
                .setTargetWorkerId(targetWorkerId).setTargetWorker(targetWorker).build();
        requireObservationRequest(request);
        return request;
    }

    /** Validate the separate original independent candidate receipt request. */
    public static void requireObservationRequest(ObserveRealtimeEventInitializationRequest request) {
        var source = requireRequest(request.getPreparation());
        var manifest = NativeDatasetReadReceiptCodec.decodeObject(source.datasetUri(), request.getCandidateManifest());
        var transaction = NativeDatasetReadReceiptCodec.decodeObject(
                source.datasetUri(), request.getCandidateTransaction());
        NativeDatasetReadReceiptCodec.digest(request.getJoinedResponseSha256());
        var owner = request.getExecutionOwner();
        var intent = request.getPreparation().getSource().getIntent();
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasCandidateManifest()
                || !request.hasCandidateTransaction() || !request.hasJoinedResponseSha256()
                || owner.getOwnerId().isBlank() || owner.getOwnerIncarnation().isBlank()
                || owner.getFencingToken() <= 0 || request.getControlEpoch() <= 0 || request.getDeadlineEpochMs() <= 0
                || !validTarget(request.getTargetWorkerId(), request.getTargetWorker())
                || request.getEventStoreIncarnation().isBlank() || request.getEventStoreIncarnation().length() > 1024
                || !request.getCandidateManifest().getRelativePath().equals(
                        "_pangrova/prepared/" + intent.getPublicationIntentId() + ".manifest")
                || !request.getCandidateTransaction().getRelativePath().equals(
                        "_transactions/1-" + intent.getTransactionUuid() + ".txn")
                || !manifest.revision().scopeSha256().equals(source.exactRevisionScopeSha256())
                || !transaction.revision().scopeSha256().equals(source.exactRevisionScopeSha256())
                || manifest.revision().sizeBytes() + transaction.revision().sizeBytes()
                        > request.getPreparation().getSource().getMetadataBudgetBytes()) {
            throw new IllegalArgumentException(
                    "Realtime observation must independently reopen the exact original candidate");
        }
    }

    private static boolean validTarget(String workerId, WorkerExecutionIdentity identity) {
        return !workerId.isBlank() && !identity.getAdmissionDomainId().isBlank()
                && !identity.getIncarnationId().isBlank() && identity.getUnknownFields().asMap().isEmpty();
    }

    /** Validate the actual independent SDK observation of both exact immutable objects. */
    public static void requireObservationResult(ObserveRealtimeEventInitializationRequest request,
            ObserveRealtimeEventInitializationResult result) {
        requireObservationRequest(request);
        if (!result.getUnknownFields().asMap().isEmpty() || !result.getSdkJoined() || result.getVersion() != 2
                || !result.getJoinedResponseSha256().equals(request.getJoinedResponseSha256())
                || !result.getOriginalManifestSha256().equals(
                        request.getPreparation().getSource().getAcceptedSnapshot().getManifestSha256())
                || !result.getCandidateManifestSha256().equals(request.getCandidateManifest().getContentSha256())
                || !result.getCandidateTransaction().equals(request.getCandidateTransaction())
                || !result.getEventStoreIncarnation().equals(request.getEventStoreIncarnation())) {
            throw new IllegalArgumentException("Independent official MemWAL reopen differs from its original metadata");
        }
    }
}
