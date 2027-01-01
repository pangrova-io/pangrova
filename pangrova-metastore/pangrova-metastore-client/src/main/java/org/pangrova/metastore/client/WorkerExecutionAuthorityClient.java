package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.IcebergWriteTaskContract;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadWorkerExecutionAuthorityRequest;
import org.pangrova.protocol.meta.v1.ReadWorkerExecutionAuthorityResponse;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Exact originally committed Worker role2 task status; cannot issue another dispatch or I/O grant.
 */
public final class WorkerExecutionAuthorityClient {
    private static final int MAX_BYTES = 4096;
    private static final int MRD_REQUEST_BYTES = 24 * 1024;
    private static final int MRD_RESPONSE_BYTES = 128 * 1024;
    private static final ByteString SOURCE =
            ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final ByteString EXECUTION =
            ByteString.copyFromUtf8("system/execution-owner/v1");
    private static final MethodDescriptor<
                    ReadWorkerExecutionAuthorityRequest, ReadWorkerExecutionAuthorityResponse>
            READ =
                    MetaWireCodec.boundedResponse(
                            ExecutionOwnerServiceGrpc.getReadWorkerExecutionAuthorityMethod(),
                            ReadWorkerExecutionAuthorityResponse.parser(),
                            MAX_BYTES);
    private static final MethodDescriptor<ReadWorkerExecutionAuthorityRequest, ReadWorkerExecutionAuthorityResponse>
            READ_MRD = MetaWireCodec.boundedResponse(
                    ExecutionOwnerServiceGrpc.getReadWorkerExecutionAuthorityMethod(),
                    ReadWorkerExecutionAuthorityResponse.parser(), MRD_RESPONSE_BYTES);
    private final Channel channel;
    private final MetaRoute root;
    private final MetaRoute registry;

    WorkerExecutionAuthorityClient(Channel channel, MetaRoute root, MetaRoute registry) {
        this.channel = Objects.requireNonNull(channel);
        this.root = Objects.requireNonNull(root);
        this.registry = Objects.requireNonNull(registry);
    }

    public record MaterializationReaderEvidence(ByteString canonicalMembership, ByteString canonicalGeneration) {
        public MaterializationReaderEvidence {
            Objects.requireNonNull(canonicalMembership);
            Objects.requireNonNull(canonicalGeneration);
            if (canonicalMembership.isEmpty() || canonicalGeneration.isEmpty()
                    || canonicalMembership.size() > 64 * 1024 || canonicalGeneration.size() > 64 * 1024) throw denied();
        }
    }

    public static final class SelectedTask {
        private final ByteString originalFramePolicy;
        private final MetaRoute sourceRoute;
        private final MetaRoute executionRoute;
        private final long originalControlEpoch;
        private final Instant expiresAt;
        private final MetaCallDeadline originalProof;
        private final IcebergWriteTaskContract.Head writeHead;
        private final MaterializationReaderEvidence materializationReader;
        private final ByteString ordinaryScalar;
        private final ByteString protectedLance;
        private final ByteString lanceQuality;
        private final ByteString materializationEmptyDeclaration;
        private final ByteString materializationNativeInput;
        private final ByteString shuffleIcebergNativeInput;

        private SelectedTask(
                MetaRoute sourceRoute,
                MetaRoute executionRoute,
                long originalControlEpoch,
                Instant expiresAt,
                MetaCallDeadline originalProof,
                IcebergWriteTaskContract.Head writeHead, MaterializationReaderEvidence materializationReader, ByteString originalFramePolicy,
                ByteString materializationEmptyDeclaration,ByteString materializationNativeInput,ByteString protectedLance,ByteString ordinaryScalar,ByteString lanceQuality,
                ByteString shuffleIcebergNativeInput) {
            this.shuffleIcebergNativeInput = shuffleIcebergNativeInput;
            this.ordinaryScalar=ordinaryScalar;
            this.lanceQuality=lanceQuality;
            this.protectedLance=protectedLance;
            this.originalFramePolicy=originalFramePolicy;
            this.sourceRoute = sourceRoute;
            this.executionRoute = executionRoute;
            this.originalControlEpoch = originalControlEpoch;
            this.expiresAt = expiresAt;
            this.originalProof = originalProof;
            this.writeHead = writeHead;
            this.materializationReader = materializationReader;
            this.materializationEmptyDeclaration=materializationEmptyDeclaration;
            this.materializationNativeInput=materializationNativeInput;
        }

        public java.util.Optional<IcebergWriteTaskContract.Head> writeHead() {
            return java.util.Optional.ofNullable(writeHead);
        }

        public java.util.Optional<ByteString> lanceQualityInput(){return lanceQuality.isEmpty()?java.util.Optional.empty():java.util.Optional.of(lanceQuality);}
        public java.util.Optional<ByteString> ordinaryScalarInput(){return ordinaryScalar.isEmpty()?java.util.Optional.empty():java.util.Optional.of(ordinaryScalar);}
        public java.util.Optional<ByteString> protectedLanceInput(){
            return protectedLance.isEmpty()?java.util.Optional.empty():java.util.Optional.of(protectedLance);
        }

        public java.util.Optional<MaterializationReaderEvidence> materializationReader() {
            return java.util.Optional.ofNullable(materializationReader);
        }

        public java.util.Optional<ByteString> materializationEmptyDeclaration() {
            return materializationEmptyDeclaration.isEmpty()?java.util.Optional.empty()
                    :java.util.Optional.of(materializationEmptyDeclaration);
        }

        public java.util.Optional<ByteString> shuffleIcebergNativeInput() {
            return shuffleIcebergNativeInput.isEmpty() ? java.util.Optional.empty() : java.util.Optional.of(shuffleIcebergNativeInput);
        }

        public java.util.Optional<ByteString> materializationNativeInput(){
            return materializationNativeInput.isEmpty()?java.util.Optional.empty():java.util.Optional.of(materializationNativeInput);
        }

        public ByteString originalFramePolicy() { return originalFramePolicy; }

        public MetaRoute sourceRoute() {
            return sourceRoute;
        }

        public MetaRoute executionRoute() {
            return executionRoute;
        }

        public long originalControlEpoch() {
            return originalControlEpoch;
        }

        public Instant expiresAt() {
            return expiresAt;
        }

        public void requireFresh() {
            originalProof.requireLive();
        }
    }

    /**
     * Same original admission seal and committed request checksum; exact current Ready Worker
     * fence.
     */
    public SelectedTask read(TaskAdmissionSealRequest seal, WorkerLease localLease, Duration cap) {
        return read(seal, localLease, cap, ByteString.EMPTY);
    }

    /** Bind the exact detached approval to the Worker read and verify its digest in the response. */
    public SelectedTask read(TaskAdmissionSealRequest seal, WorkerLease localLease, Duration cap,
            ByteString approval) {
        return read(seal, localLease, SelectionBudget.start(seal, cap), approval);
    }

    /** Start before joining a renewal. Both membership checks share the same clock samples as the RPC. */
    record SelectionBudget(Instant deadline, MetaCallDeadline workflow) {
        static SelectionBudget start(TaskAdmissionSealRequest seal, Duration cap) {
            var task = Instant.ofEpochMilli(seal.getDeadlineEpochMs());
            var call = MetaCallDeadline.absoluteAfter(cap);
            var end = task.isBefore(call) ? task : call;
            return new SelectionBudget(end, MetaCallDeadline.start(end, cap));
        }
    }

    SelectedTask read(TaskAdmissionSealRequest seal, WorkerLease localLease, SelectionBudget budget,
            ByteString approval) {
        return select(seal, localLease, budget, approval, false).orElseThrow(WorkerExecutionAuthorityClient::denied);
    }

    /** Confirms only the original maintenance closure. No execution credential escapes this method. */
    void requireCompactionSeal(TaskAdmissionSealRequest seal, WorkerLease localLease, SelectionBudget budget) {
        if (select(seal, localLease, budget, ByteString.EMPTY, true).isPresent()) throw denied();
    }

    private java.util.Optional<SelectedTask> select(TaskAdmissionSealRequest seal, WorkerLease localLease,
            SelectionBudget budget, ByteString approval, boolean sealOnly) {
        if (sealOnly && !approval.isEmpty()) throw denied();
        if (approval.size() > Math.max(SubmitTaskRequest.MAX_READ_APPROVAL_BYTES,
                SubmitTaskRequest.MAX_WRITE_APPROVAL_BYTES)) {
            throw denied();
        }
        approval = MetaWireCodec.snapshot(approval);
        boolean scalar = approval.startsWith(SubmitTaskRequest.ORDINARY_LANCE_SCALAR_PREFIX);
        boolean datasetFlight=approval.startsWith(SubmitTaskRequest.DATASET_BLOB_FLIGHT_PREFIX);
        boolean lanceQuality=approval.startsWith(org.pangrova.protocol.catalog.LanceQualityTaskContract.MARKER);
        boolean generationTask = approval.startsWith(SubmitTaskRequest.GENERATION_PREFIX);
        boolean datasetSnapshot = approval.startsWith(SubmitTaskRequest.DATASET_SNAPSHOT_SCAN_PREFIX);
        boolean protectedLance = approval.startsWith(SubmitTaskRequest.PROTECTED_LANCE_READ_PREFIX);
        boolean external = approval.startsWith(SubmitTaskRequest.EXTERNAL_LANCE_READ_PREFIX);
        boolean iceberg = SubmitTaskRequest.isIcebergRead(approval);
        boolean write = approval.startsWith(SubmitTaskRequest.ICEBERG_WRITE_PREFIX);
        boolean refresh=org.pangrova.protocol.catalog.MaterializationTaskContract.isApproval(approval);
        boolean empty=approval.startsWith(org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.MARKER);
        boolean nativeInput=org.pangrova.protocol.catalog.MaterializationTaskContract.isNativeApproval(approval);
        boolean paimonRead = SubmitTaskRequest.isPaimonRead(approval);
        boolean paimon = SubmitTaskRequest.isPaimonWrite(approval);
        boolean cdc = approval.startsWith(SubmitTaskRequest.ICEBERG_CDC_PREFIX);
        boolean event = approval.startsWith(SubmitTaskRequest.REALTIME_EVENT_PREFIX);
        boolean remote = approval.startsWith(SubmitTaskRequest.REMOTE_SHUFFLE_PREFIX);
        boolean nativeShuffle = org.pangrova.protocol.catalog.RemoteShuffleAdmission.nativeInput(approval);
        boolean ordinary = approval.startsWith(SubmitTaskRequest.LANCE_ORDINARY_PREFIX);
        int limit = write || paimon || refresh || event || ordinary || cdc
                ? SubmitTaskRequest.MAX_WRITE_APPROVAL_BYTES : SubmitTaskRequest.MAX_READ_APPROVAL_BYTES;
        if (approval.size() > limit) throw denied();
        boolean embedding = approval.startsWith(SubmitTaskRequest.EMBEDDING_PREFIX);
        boolean quality = approval.startsWith(SubmitTaskRequest.QUALITY_READ_PREFIX);
        boolean reader = approval.startsWith(SubmitTaskRequest.MATERIALIZATION_READER_PREFIX);
        boolean literal = !(generationTask || paimonRead || iceberg || quality || write || paimon || external || embedding
                || refresh || reader || scalar || datasetFlight || datasetSnapshot || lanceQuality || protectedLance || event || ordinary || remote || cdc);
        var approvalDigest = approval.isEmpty() ? ByteString.EMPTY
                : ByteString.copyFrom(Sha256Digests.sha256().digest(approval.toByteArray()));
        if (!localLease.hasFence() || !localLease.hasRegistrationRevision()
                || localLease.getLifecycle() != org.pangrova.protocol.meta.v1.WorkerLifecycle.WORKER_READY
                || !localLease.hasCommittedExpiresAt()) {
            throw denied();
        }
        var localFence = localLease.getFence();
        if (!seal.hasAttempt() || !seal.hasCanonicalRequestChecksum() || !localFence.hasIdentity()) {
            throw denied();
        }
        var attempt = seal.getAttempt();
        var owner = attempt.getExecutionOwner();
        var worker = localFence.getIdentity();
        if (!attempt.hasExecutionOwner()
                || !attempt.hasWorkerExecutionIdentity()
                || !worker.getAdmissionDomainId()
                        .equals(attempt.getWorkerExecutionIdentity().getAdmissionDomainId())
                || !worker.getIncarnationId()
                        .equals(attempt.getWorkerExecutionIdentity().getIncarnationId())
                || attempt.getControlEpoch() <= 0
                || owner.getFencingToken() <= 0) throw denied();
        ByteString requestSha = seal.getCanonicalRequestChecksum().getDigest();
        boolean sha256 = switch (seal.getCanonicalRequestChecksum().getAlgorithm()) {
            case ALGORITHM_SHA256 -> true;
            case ALGORITHM_UNSPECIFIED, UNRECOGNIZED -> false;
        };
        if (requestSha.size() != 32 || !sha256) {
            throw denied();
        }
        ByteString attemptSha =
                ByteString.copyFrom(Sha256Digests.sha256().digest(attempt.toByteArray()));
        ByteString sealSha = ByteString.copyFrom(Sha256Digests.sha256().digest(seal.toByteArray()));
        var startWall = Instant.now();
        var localExpiry = MetaWireCodec.decodeInstant(localLease.getCommittedExpiresAt());
        var statusDeadline = localExpiry.isBefore(budget.deadline()) ? localExpiry : budget.deadline();
        var workflow = budget.workflow();
        workflow.limit(statusDeadline);
        var selector = ReadWorkerExecutionAuthorityRequest.newBuilder();
        if (sealOnly) selector.setCompactionSealOnly(true);
        var original = selector
                        .setRootRoute(MetaWireCodec.encodeRoute(root))
                        .setWorkerRegistryRoute(MetaWireCodec.encodeRoute(registry))
                        .setExecutionId(attempt.getQueryOrJobId())
                        .setTaskId(attempt.getTaskId())
                        .setOwnerId(owner.getOwnerId())
                        .setOwnerIncarnation(owner.getOwnerIncarnation())
                        .setFencingToken(owner.getFencingToken())
                        .setAttemptSha256(attemptSha)
                        .setCanonicalAttemptBody(attempt.toByteString())
                        .setOriginalRequestSha256(requestSha)
                        .setAdmissionSealSha256(sealSha)
                        .setTableFreeApproval(literal ? approval : ByteString.EMPTY)
                        .setExternalLanceReadApproval(external ? approval : ByteString.EMPTY)
                        .setOrdinaryLanceScalarApproval(scalar ? approval : ByteString.EMPTY)
                        .setGenerationApproval(generationTask ? approval : ByteString.EMPTY)
                        .setDatasetSnapshotScanApproval(datasetSnapshot ? approval : ByteString.EMPTY)
                        .setDatasetBlobFlightApproval(datasetFlight?approval:ByteString.EMPTY)
                        .setLanceQualityApproval(lanceQuality?approval:ByteString.EMPTY)
                        .setProtectedLanceReadApproval(protectedLance ? approval : ByteString.EMPTY)
                        .setIcebergReadApproval(iceberg ? approval : ByteString.EMPTY)
                        .setMaterializationApproval(refresh ? approval : ByteString.EMPTY)
                        .setMaterializationReaderApproval(reader ? approval : ByteString.EMPTY)
                        .setIcebergWriteApproval(write ? approval : ByteString.EMPTY)
                        .setRemoteShuffleApproval(remote ? approval : ByteString.EMPTY)
                        .setLanceOrdinaryApproval(ordinary ? approval : ByteString.EMPTY)
                        .setIcebergCdcApproval(cdc ? approval : ByteString.EMPTY)
                        .setRealtimeEventApproval(event ? approval : ByteString.EMPTY)
                        .setPaimonReadApproval(paimonRead ? approval : ByteString.EMPTY)
                        .setPaimonWriteApproval(paimon ? approval : ByteString.EMPTY)
                        .setEmbeddingApproval(embedding ? approval : ByteString.EMPTY)
                        .setQualityReadApproval(quality ? approval : ByteString.EMPTY)
                        .setOriginalControlEpoch(attempt.getControlEpoch())
                        .setStatusDeadline(
                                MetaWireCodec.encodeInstant(statusDeadline))
                        .build();
        if (original.getSerializedSize() > (reader ? MRD_REQUEST_BYTES : MAX_BYTES)) throw denied();
        var response =
                ClientCalls.blockingUnaryCall(
                        channel,
                        reader || empty || nativeInput || nativeShuffle || protectedLance || scalar || lanceQuality ? READ_MRD : READ,
                        CallOptions.DEFAULT.withDeadlineAfter(
                                workflow.remainingNanos(), TimeUnit.NANOSECONDS),
                        original);
        workflow.requireLive();
        if (response.hasUnavailable()) {
            var status = switch (response.getUnavailable().getReason()) {
                case PERMISSION_DENIED -> Status.PERMISSION_DENIED;
                case DEADLINE_EXCEEDED -> Status.DEADLINE_EXCEEDED;
                case NO_QUORUM, UNAVAILABLE, STALE_ROUTE -> Status.UNAVAILABLE;
                case REASON_UNSPECIFIED, UNRECOGNIZED -> Status.DATA_LOSS;
            };
            throw status.withDescription("No current original Worker task observation").asRuntimeException();
        }
        if (!response.hasObservation()) {
            throw Status.DATA_LOSS.withDescription("Missing original Worker task response").asRuntimeException();
        }
        var v = response.getObservation();
        if (v.hasCompactionSealOnly() != sealOnly || v.getCompactionSealOnly() != sealOnly
                || !v.hasRootRoute()
                || !v.getRootRoute().equals(original.getRootRoute())
                || !v.hasWorkerRegistryRoute()
                || !v.getWorkerRegistryRoute().equals(original.getWorkerRegistryRoute())
                || !v.hasApplied()
                || !v.getApplied().hasTerm()
                || !v.getApplied().hasNodeId()
                || !v.getApplied().hasIndex()
                || !v.hasTaskRevision()
                || v.getTaskRevision() == 0
                || Long.compareUnsigned(v.getTaskRevision(), v.getApplied().getIndex()) > 0
                || !v.hasWorkerEnrollmentRevision()
                || v.getWorkerEnrollmentRevision() == 0
                || Long.compareUnsigned(v.getWorkerEnrollmentRevision(), v.getApplied().getIndex())
                        > 0
                || !v.hasWorkerRegistrationRevision()
                || v.getWorkerRegistrationRevision() != localLease.getRegistrationRevision()
                || Long.compareUnsigned(
                                v.getWorkerRegistrationRevision(), v.getApplied().getIndex())
                        > 0
                || Long.compareUnsigned(
                                v.getWorkerEnrollmentRevision(), v.getWorkerRegistrationRevision())
                        > 0
                || !v.hasSelectedWorker()
                || !v.getSelectedWorker().equals(localFence)
                || !v.getAttemptSha256().equals(attemptSha)
                || !v.getOriginalRequestSha256().equals(requestSha)
                || !v.getAdmissionSealSha256().equals(sealSha)
                || !v.getTableFreeApprovalSha256().equals(
                        literal ? approvalDigest : ByteString.EMPTY)
                || !v.getOrdinaryLanceScalarApprovalSha256().equals(scalar ? approvalDigest : ByteString.EMPTY)
                || !v.getGenerationApprovalSha256().equals(generationTask ? approvalDigest : ByteString.EMPTY)
                || !v.getDatasetSnapshotScanApprovalSha256().equals(datasetSnapshot ? approvalDigest : ByteString.EMPTY)
                || !v.getDatasetBlobFlightApprovalSha256().equals(datasetFlight?approvalDigest:ByteString.EMPTY)
                || !v.getLanceQualityApprovalSha256().equals(lanceQuality?approvalDigest:ByteString.EMPTY)
                || !v.getProtectedLanceReadApprovalSha256().equals(protectedLance ? approvalDigest : ByteString.EMPTY)
                || !v.getExternalLanceReadApprovalSha256().equals(external ? approvalDigest : ByteString.EMPTY)
                || !v.getEmbeddingApprovalSha256().equals(embedding ? approvalDigest : ByteString.EMPTY)
                || !v.getQualityReadApprovalSha256().equals(quality ? approvalDigest : ByteString.EMPTY)
                || !v.getIcebergReadApprovalSha256().equals(iceberg ? approvalDigest : ByteString.EMPTY)
                || !v.getMaterializationApprovalSha256().equals(refresh ? approvalDigest : ByteString.EMPTY)
                || !v.getMaterializationReaderApprovalSha256().equals(reader ? approvalDigest : ByteString.EMPTY)
                || !v.getIcebergWriteApprovalSha256().equals(write ? approvalDigest : ByteString.EMPTY)
                || !v.getRemoteShuffleApprovalSha256().equals(remote ? approvalDigest : ByteString.EMPTY)
                || !v.getLanceOrdinaryApprovalSha256().equals(ordinary ? approvalDigest : ByteString.EMPTY)
                || !v.getIcebergCdcApprovalSha256().equals(cdc ? approvalDigest : ByteString.EMPTY)
                || !v.getRealtimeEventApprovalSha256().equals(event ? approvalDigest : ByteString.EMPTY)
                || !v.getPaimonReadApprovalSha256().equals(paimonRead ? approvalDigest : ByteString.EMPTY)
                || !v.getPaimonWriteApprovalSha256().equals(paimon ? approvalDigest : ByteString.EMPTY)
                || !v.hasOriginalControlEpoch()
                || v.getOriginalControlEpoch() != attempt.getControlEpoch()
                || !v.hasObservedAt()
                || !v.hasExpiresAt()) throw denied();
        if (!v.hasSelectedSourceRoute() || !v.hasSelectedExecutionRoute()) throw denied();
        var source = selected(v.getSelectedSourceRoute(), SOURCE);
        var execution = selected(v.getSelectedExecutionRoute(), EXECUTION);
        if (execution.authorityEpoch() != attempt.getControlEpoch()) throw denied();
        Instant observed = MetaWireCodec.decodeInstant(v.getObservedAt());
        Instant expiry = MetaWireCodec.decodeInstant(v.getExpiresAt());
        if (observed.isAfter(Instant.now())
                || !expiry.isAfter(observed)
                || expiry.isAfter(statusDeadline)
                || expiry.isAfter(startWall.plusSeconds(5))) throw denied();
        workflow.limit(expiry);
        workflow.requireLive();
        if ((write || refresh || cdc) != v.hasIcebergWriteHead()) throw denied();
        IcebergWriteTaskContract.Head head = null;
        if (write || refresh || cdc) {
            var selected = v.getIcebergWriteHead();
            try {
                var ref = ImmutableRootRefCodec.decodeObject(
                        selected.getCanonicalMetadataRef().toByteArray(), Long.MAX_VALUE);
                head = new IcebergWriteTaskContract.Head(selected.getTableLocation(),
                        selected.getMetadataLocation(), selected.getFormatVersion(), ref.revision(),
                        ref.contentSha256());
            } catch (java.io.IOException | IllegalArgumentException invalid) {
                throw denied();
            }
        }
        var qualityInput=v.getLanceQualityInput();
        if(lanceQuality!=!qualityInput.isEmpty() || qualityInput.size()>96*1024)throw denied();
        var scalarInput=v.getOrdinaryLanceScalarInput();
        if(scalar!=!scalarInput.isEmpty() || scalarInput.size()>96*1024)throw denied();
        var protectedInput=v.getProtectedLanceInput();
        if(protectedLance!=!protectedInput.isEmpty() || protectedInput.size()>96*1024)throw denied();
        var membership = v.getMaterializationReaderOriginalMembership();
        var generation = v.getMaterializationReaderGeneration();
        if (reader && (membership.isEmpty() || generation.isEmpty())
                || !reader && (!membership.isEmpty() || !generation.isEmpty())) throw denied();
        var materializationReader = reader ? new MaterializationReaderEvidence(membership, generation) : null;
        ByteString policy = v.getOriginalSourceFramePolicySha256();
        if (v.hasOriginalSourceFramePolicySha256() && (policy.size() != 32 || !approval.isEmpty()
                || policy.equals(ByteString.copyFrom(new byte[32])))) throw denied();
        var emptyDeclaration=v.getMaterializationEmptyDeclaration();
        if (empty!=!emptyDeclaration.isEmpty() || emptyDeclaration.size()>64*1024) throw denied();
        var shuffleInput = v.getShuffleIcebergNativeInput();
        if (nativeShuffle != !shuffleInput.isEmpty() || shuffleInput.size() > 64 * 1024
                || nativeShuffle && (!remote || nativeInput)) throw denied();
        if (nativeShuffle) {
            try {
                ShuffleNativeEvidence.require(approval, worker.getWorkerId(), shuffleInput);
            } catch (java.io.IOException | IllegalArgumentException invalid) {
                throw denied();
            }
            workflow.requireLive();
        }
        var nativeEvidence=v.getMaterializationNativeInput();
        if(nativeInput!=!nativeEvidence.isEmpty()||nativeEvidence.size()>64*1024)throw denied();
        if (sealOnly) {
            if (v.hasOriginalSourceFramePolicySha256()) throw denied();
            return java.util.Optional.empty();
        }
        return java.util.Optional.of(new SelectedTask(source, execution, attempt.getControlEpoch(), expiry, workflow,
                head, materializationReader, policy,emptyDeclaration,nativeEvidence,protectedInput,scalarInput,qualityInput,shuffleInput));
    }

    private MetaRoute selected(ReadRoute actual, ByteString scope) {
        if (!actual.getScopeId().equals(scope)
                || !Arrays.equals(root.groupId(), actual.getGroupId().toByteArray())
                || !Arrays.equals(
                        root.clusterIncarnation(), actual.getClusterIncarnation().toByteArray())
                || !actual.hasOwnerEpoch()
                || !actual.hasDirectoryRevision()
                || !actual.hasAuthorityEpoch()) throw denied();
        return new MetaRoute(
                actual.getClusterIncarnation().toByteArray(),
                actual.getGroupId().toByteArray(),
                actual.getScopeId().toByteArray(),
                actual.getOwnerEpoch(),
                actual.getDirectoryRevision(),
                actual.getAuthorityEpoch());
    }

    private static RuntimeException denied() {
        return Status.PERMISSION_DENIED
                .withDescription("Original selected Worker task authority unavailable")
                .asRuntimeException();
    }
}
