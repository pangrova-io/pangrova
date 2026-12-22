package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.LanceMutationSource;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.LanceRealtimeMergeData;
import org.pangrova.protocol.v2.LanceRealtimeMergeObservation;
import org.pangrova.protocol.v2.LanceRealtimeMergePlan;
import org.pangrova.protocol.v2.LanceRealtimeMergePrepared;
import org.pangrova.protocol.v2.LanceRealtimeMergeRequest;
import org.pangrova.protocol.v2.LanceRealtimeMergeResult;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.util.UUID;

/** Exact original generation and bounded local stage. The catalog independently owns every issuance and ACK. */
public final class NativeRealtimeMergeCodec {
    private static final long MIB = 1024L * 1024;
    private static final int MAX_WIRE = 2 * 1024 * 1024;
    private static final int MAX_MEMBERS = 251;
    private static final ByteString EMPTY_DIGEST = ByteString.copyFrom(new byte[32]);

    private NativeRealtimeMergeCodec() {}

    public static ByteString digest(Message message) {
        return ProtocolChecksums.sha256(message.toByteArray()).getDigest();
    }

    private static boolean checksum(ByteString digest) {
        return digest.size() == 32 && !digest.equals(EMPTY_DIGEST);
    }

    private static boolean valid(String workerId, WorkerExecutionIdentity identity) {
        return !workerId.isBlank() && !identity.getAdmissionDomainId().isBlank()
                && !identity.getIncarnationId().isBlank() && identity.getUnknownFields().asMap().isEmpty();
    }

    /** Validate the maintenance envelope before acquiring the actual Worker catalog lease. */
    public static NativeRealtimeHistoryReadCodec.ReadSelection requireRequest(LanceRealtimeMergeRequest request) {
        var plan = request.getPlan();
        var selection = plan.getSelection();
        var read = NativeRealtimeHistoryReadCodec.requireSelection(selection,
                selection.getStage().getAcceptedBase().getCatalog());
        var source = read.source();
        if (request.getSerializedSize() > MAX_WIRE || !request.getUnknownFields().asMap().isEmpty()
                || !plan.getUnknownFields().asMap().isEmpty() || source.version() != 2
                || !checksum(plan.getCommittedFingerprint())
                || !selection.getStage().getCommitFingerprint().equals(plan.getCommittedFingerprint())
                || !selection.getPhysicalProjectionList().equals(RealtimeCdcEventSchema.names())
                || selection.getMembersCount() > MAX_MEMBERS) {
            throw new IllegalArgumentException("Realtime merge requires the complete original committed selection");
        }
        NativeRealtimeHistoryReadCodec.requireImmutableRetention(selection, plan.getDeadlineEpochMs());
        NativeRealtimeHistoryReadCodec.requireBaseMembers(source.version(), selection.getMembersList(),
                plan.getMetadataBytes() - source.manifestSize());
        requireOwner(plan, source);
        requireBudget(plan, read.originalStage().revision().sizeBytes());
        switch (request.getOperationCase()) {
            case PREPARE -> {
                if (!request.getPrepare()) throw new IllegalArgumentException("Missing original merge preparation");
            }
            case PUT -> {
                var put = request.getPut();
                if (!put.getUnknownFields().asMap().isEmpty() || !checksum(put.getPreparationSha256())
                        || !Sha256Digests.isSha256Hex(put.getReservationId())) {
                    throw new IllegalArgumentException("Original merge transfer lacks its reserved data slot");
                }
                requireData(plan, put.getData());
            }
            case OBSERVE -> requireObserver(plan, source, request.getObserve());
            case RETIRE_PREPARATION_SHA256 -> {
                if (!checksum(request.getRetirePreparationSha256())) {
                    throw new IllegalArgumentException("Original merge retirement lacks its exact sealed stage");
                }
            }
            default -> throw new IllegalArgumentException("No original realtime merge operation");
        }
        return read;
    }

    private static void requireOwner(LanceRealtimeMergePlan plan, AcceptedSourceSnapshot source) {
        requireIntent(plan, source);
        var owner = plan.getExecutionOwner();
        if (!plan.getSecurity().getUnknownFields().asMap().isEmpty()
                || !source.tenant().equals(plan.getSecurity().getTenantId())
                || plan.getSecurity().getPrincipal().isBlank()
                || plan.getExecutionId().isBlank() || !owner.getUnknownFields().asMap().isEmpty()
                || owner.getOwnerId().isBlank() || owner.getOwnerIncarnation().isBlank() || owner.getFencingToken() <= 0
                || plan.getControlEpoch() <= 0 || plan.getDeadlineEpochMs() <= 0
                || !valid(plan.getTargetWorkerId(), plan.getTargetWorker())) {
            throw new IllegalArgumentException("Invalid original realtime merge execution owner");
        }
    }

    private static void requireIntent(LanceRealtimeMergePlan plan, AcceptedSourceSnapshot source) {
        var intent = plan.getIntent();
        var transaction = UUID.fromString(intent.getTransactionUuid());
        if (!intent.getUnknownFields().asMap().isEmpty() || !Sha256Digests.isSha256Hex(intent.getPublicationIntentId())
                || source.membershipId().equals(intent.getPublicationIntentId()) || intent.getTimestampEpochNanos() <= 0
                || !transaction.toString().equals(intent.getTransactionUuid()) || transaction.equals(new UUID(0, 0))) {
            throw new IllegalArgumentException("Invalid original realtime merge publication identity");
        }
    }

    private static void requireBudget(LanceRealtimeMergePlan plan, long fragment) {
        if (plan.getMetadataBytes() <= 0 || plan.getMetadataBytes() > NativeRealtimeHistoryReadCodec.MAX_METADATA_BYTES
                || plan.getNativeMemoryBytes() < fragment
                || plan.getNativeMemoryBytes() > NativeRealtimeHistoryReadCodec.MAX_DECODED_BYTES
                || plan.getPhysicalReadBytes() < fragment
                || plan.getPhysicalReadBytes() > NativeRealtimeHistoryReadCodec.MAX_READ_BYTES
                || plan.getDataBytes() <= 0 || plan.getDataBytes() > 64 * MIB
                || plan.getObservationBytes() <= 0 || plan.getObservationBytes() > 512 * MIB) {
            throw new IllegalArgumentException("Invalid realtime merge resource reservation");
        }
    }

    private static void requireData(LanceRealtimeMergePlan plan, LanceRealtimeMergeData data) {
        AcceptedSourceSnapshot.requireRelativePath(data.getRelativePath());
        if (!data.getUnknownFields().asMap().isEmpty() || !checksum(data.getSha256())
                || data.getSizeBytes() <= 0 || data.getSizeBytes() > plan.getDataBytes()
                || !data.getRelativePath().matches("data/[^/]+\\.lance")) {
            throw new IllegalArgumentException("Realtime merge data differs from its original allocation");
        }
    }

    private static void requireReceipt(AcceptedSourceSnapshot source, LanceReadObjectReceipt wire) {
        var receipt = NativeDatasetReadReceiptCodec.decodeObject(source.datasetUri(), wire);
        receipt.toMembershipReceipt(new CatalogObjectMembership.Scope(
                source.exactRevisionScopeSha256(), source.datasetUri()));
        if (receipt.revision().sizeBytes() <= 0) {
            throw new IllegalArgumentException("Realtime merge output is empty");
        }
    }

    private static void requireObserver(LanceRealtimeMergePlan plan, AcceptedSourceSnapshot source,
            LanceRealtimeMergeObservation observer) {
        var manifest = observer.getManifest();
        var transaction = observer.getTransaction();
        var data = observer.getData();
        requireReceipt(source, manifest);
        requireReceipt(source, transaction);
        requireReceipt(source, data);
        if (!observer.getUnknownFields().asMap().isEmpty() || !checksum(observer.getPreparationSha256())
                || !valid(observer.getObserverWorkerId(), observer.getObserverWorker())
                || plan.getTargetWorkerId().equals(observer.getObserverWorkerId())
                || plan.getTargetWorker().equals(observer.getObserverWorker())
                || !manifest.getRelativePath().equals(
                        "_pangrova/prepared/" + plan.getIntent().getPublicationIntentId() + ".manifest")
                || !transaction.getRelativePath().equals(transactionPath(plan))
                || manifest.getRevision().getSizeBytes()
                        > plan.getMetadataBytes() - transaction.getRevision().getSizeBytes()
                || !data.getRelativePath().matches("data/[^/]+\\.lance")
                || data.getRevision().getSizeBytes() > plan.getDataBytes()) {
            throw new IllegalArgumentException("Invalid independent original realtime merge observation");
        }
    }

    /** Validate exact request/response provenance, including the actual data slot on an immutable provider ACK. */
    public static void requireResult(LanceRealtimeMergeRequest request, LanceRealtimeMergeResult result) {
        var original = requireRequest(request);
        var plan = request.getPlan();
        if (!result.getUnknownFields().asMap().isEmpty() || !digest(request).equals(result.getRequestSha256())) {
            throw new IllegalArgumentException("Realtime merge result differs from the issued request");
        }
        switch (request.getOperationCase()) {
            case PREPARE -> requirePrepared(plan, result.getPrepared());
            case PUT -> {
                var data = request.getPut().getData();
                var receipt = result.getAcknowledged();
                requireReceipt(original.source(), receipt);
                if (!receipt.getRelativePath().equals(data.getRelativePath())
                        || receipt.getRevision().getSizeBytes() != data.getSizeBytes()
                        || !receipt.getContentSha256().getDigest().equals(data.getSha256())) {
                    throw new IllegalArgumentException("Realtime merge ACK differs from the exact reserved output");
                }
            }
            case OBSERVE -> {
                if (result.getObservedReadBytes() <= 0
                        || result.getObservedReadBytes() > plan.getPhysicalReadBytes() + plan.getObservationBytes()) {
                    throw new IllegalArgumentException("Incomplete original realtime merge observation");
                }
            }
            case RETIRE_PREPARATION_SHA256 -> {
                if (!result.getRetired()) throw new IllegalArgumentException("Unconfirmed realtime merge retirement");
            }
            default -> throw new IllegalArgumentException("Missing original realtime merge result");
        }
    }

    private static String transactionPath(LanceRealtimeMergePlan plan) {
        return "_transactions/2-" + plan.getIntent().getTransactionUuid() + ".txn";
    }

    private static void requirePrepared(LanceRealtimeMergePlan plan, LanceRealtimeMergePrepared prepared) {
        var candidate = prepared.getCandidate();
        var source = LanceMutationSource.newBuilder().setIntent(plan.getIntent())
                .setAcceptedSnapshot(plan.getSelection().getStage().getAcceptedBase()).build();
        NativeDatasetMutationCodec.requireCandidate(source, candidate, prepared.getCandidateVersion(),
                prepared.getSdkJoined(), prepared.getTransactionBytes());
        requireData(plan, prepared.getData());
        if (!prepared.getUnknownFields().asMap().isEmpty() || !digest(plan).equals(prepared.getPlanSha256())
                || prepared.getRequestedReadBytes() <= 0
                || prepared.getRequestedReadBytes() > plan.getPhysicalReadBytes()
                || !candidate.getTransactionRelativePath().equals(transactionPath(plan))
                || candidate.getCandidateManifestBytes().size() + (long) prepared.getTransactionBytes().size()
                    > plan.getMetadataBytes()) {
            throw new IllegalArgumentException("Realtime merge preparation differs from its original SDK reservation");
        }
    }
}
