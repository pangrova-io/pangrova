package org.pangrova.worker.dataset;

import com.google.protobuf.ByteString;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.protocol.catalog.LanceBlobStageControlCodec;
import org.pangrova.protocol.catalog.LanceBlobStageMemberCodec;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec;
import org.pangrova.protocol.v2.LanceBlobStageMemberRequest;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveRequest;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobStageMemberResult;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.worker.catalog.CatalogControlLease;
import org.pangrova.protocol.v2.QualifiedLanceOssBlobWrite.OwnerRole;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.catalog.WorkerStorageRevisionScope;
import org.pangrova.worker.exception.ControlAdmissionRejectedException;
import org.pangrova.worker.exception.ControlDeadlineExceededException;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.memory.AllocationListener;
import org.pangrova.worker.task.TaskManager;

import java.util.Optional;

/** One local stage owner retains its original catalog and memory grant across private commands. */
@ThreadSafe
final class NativeLanceStageControl implements AutoCloseable {
    private static final long MIB = 1024L * 1024;
    private static final int MAX_RETAINED_OBSERVERS = 256;
    private final TaskManager tasks;
    private final WorkerCatalogRuntime catalogs;
    private final AllocationListener allocation;
    private Active active;
    private final java.util.Set<String> genesisRetirements = new java.util.HashSet<>();
    private final LanceBlobRetirementCache retirements = new LanceBlobRetirementCache();
    private final java.util.Map<String, Long> observerDeadlines = new java.util.HashMap<>();

    NativeLanceStageControl(TaskManager tasks, WorkerCatalogRuntime catalogs, AllocationListener allocation) {
        this.tasks = tasks;
        this.catalogs = catalogs;
        this.allocation = allocation;
    }

    synchronized byte[] execute(RuntimeCommand command) throws InvalidProtocolBufferException {
        var type = command.getCommandType();
        var request = command.getPayload().unpack(LanceBlobStageControlRequest.class);
        LanceBlobStageControlCodec.requireRequest(type, request);
        requireCurrent(request);
        if (type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE) {
            return prepare(command, request);
        }
        if (type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT) {
            return acknowledgeRetirement(request);
        }
        if (type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_RETIRE) {
            var replay = retirements.replay(request);
            if (replay.isPresent()) {
                byte[] original = replay.orElseThrow();
                if (genesisRetirements.contains(request.getInvocationId())) {
                    var retired = requireResult(type, request, original);
                    tasks.recordNativeStageResult(request, request.getInvocationId(), 7, null, retired.toByteString());
                }
                return original;
            }
        }
        if (active == null) return state(request, LanceBlobStageControlResult.State.ABSENT);
        requireOriginal(active.original(), request);
        requireCurrent(request);
        byte[] response = call(command, active.catalog());
        var result = requireResult(command.getCommandType(), request, response);
        if (result != null && result.getState() == LanceBlobStageControlResult.State.RETIRED) {
            // Keep the exact response before releasing the actual local
            // resource. Lost HTTP responses can replay this retirement until
            // the original Coordinator has durably acknowledged its digest.
            retirements.retain(active.original(), response,
                    ProtocolChecksums.sha256(result.toByteArray()).getDigest());
            boolean genesis = active.genesis();
            if (genesis) genesisRetirements.add(request.getInvocationId());
            release();
            if (genesis) tasks.recordNativeStageResult(request, request.getInvocationId(), 7, null, result.toByteString());
        } else if (active.genesis() && result != null && result.hasInventory()) {
            int action = switch (type) {
                case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_FINALIZE_EXTENT, RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE_EXTENT -> 6;
                case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE -> 2;
                default -> 0;
            };
            if (action != 0) tasks.recordNativeStageResult(request, request.getInvocationId(), action, null,
                    result.getInventory().toByteString());
        }
        return response;
    }

    /** Select only the original elected Meta producer corridor. This correlation is not an authorization:
     * Meta independently checks the stored current source, issuer, Worker certificate, lease and phase on every report. */
    private static boolean originalMetaDispatch(LanceBlobStageControlRequest stage) {
        if (stage.getRequestSha256().size()!=32 || stage.getPublicationIntentSha256().size()!=32) return false;
        var hex=java.util.HexFormat.of();
        return stage.getInvocationId().equals(org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                "pangrova-original-native-genesis:"+hex.formatHex(stage.getPublicationIntentSha256().toByteArray())+":"
                        +hex.formatHex(stage.getRequestSha256().toByteArray())).substring(0,32));
    }

    private byte[] prepare(RuntimeCommand command, LanceBlobStageControlRequest request)
            throws InvalidProtocolBufferException {
        if (active != null || !retirements.canPrepare(request.getInvocationId()) || allocation == null) {
            throw new ControlAdmissionRejectedException();
        }
        long requested = resourceGrant(request);
        CatalogControlLease lease = stageLease(request, OwnerRole.STAGE_PRODUCER, request.getRequestSha256());
        long granted = 0;
        boolean entered = false;
        try {
            requireStageScope(request, lease);
            for (var winner : request.getInput().getWinnersList()) {
                var authority = winner.getIssuedTask().getStorageAuthority();
                boolean oss = originalOss(request);
                if (oss) ArtifactStorageAuthorityContract.validateQualifiedVersionedCandidate(authority);
                else ArtifactStorageAuthorityContract.validate(authority);
                if (!authority.getCatalog().equals(request.getCatalog())) {
                    throw new IllegalArgumentException("Original input differs from its catalog deployment");
                }
                lease.requireDatasetLocation(authority.getRootUri());
                org.pangrova.common.file.StorageObjectScope.contained(oss ? "oss" : "s3", request.getDatasetUri(),
                        authority.getRootUri());
                if (oss) {
                    WorkerStorageRevisionScope.requireOriginalBlobInputScope(authority, lease.storageBinding());
                } else {
                    WorkerStorageRevisionScope.require(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                            authority.getRootUri(), authority.getExactRevisionScopeSha256(), lease.storageBinding());
                }
                for (var object : winner.getObjectsList()) lease.requireDatasetLocation(object.getOpaqueUri());
            }
            if (request.getInput().hasAppendBase()) {
                var parent = request.getInput().getAppendBase().getReceipts();
                lease.requireDatasetLocation(request.getDatasetUri() + "/" + parent.getManifest().getRelativePath());
                for (var member : parent.getObjectsList()) {
                    lease.requireDatasetLocation(request.getDatasetUri() + "/" + member.getRelativePath());
                }
                var segmentManifest = request.getInput().getAppendBase();
                if (segmentManifest.hasSegmentManifest()) {
                    lease.requireDatasetLocation(request.getDatasetUri() + "/"
                            + segmentManifest.getSegmentManifest().getRelativePath());
                }
            }
            requireCurrent(request);
            granted = allocation.reserve(requested);
            if (granted != requested) throw new ControlAdmissionRejectedException();
            requireCurrent(request);
            active = new Active(request.toBuilder().clearInput().clearExtentSuccessorWitness().build(), lease, granted, originalMetaDispatch(request));
            // Any entered outcome retains the original owner until explicit
            // local retirement or process drain. Never repeat SDK prepare.
            entered = true;
            byte[] response = call(command, lease);
            var joined = requireResult(command.getCommandType(), request, response);
            if (active.genesis() && joined != null && joined.hasInventory()) {
                tasks.recordNativeStageResult(request, request.getInvocationId(), 2, null, joined.getInventory().toByteString());
            }
            return response;
        } finally {
            if (!entered) {
                try {
                    if (granted > 0) allocation.unreserve(granted);
                } finally {
                    lease.close();
                }
            }
        }
    }

    synchronized byte[] executeMember(RuntimeCommand command) throws InvalidProtocolBufferException {
        var type = command.getCommandType();
        var request = command.getPayload().unpack(LanceBlobStageMemberRequest.class);
        LanceBlobStageMemberCodec.requireRequest(type, request);
        var stage = request.getStage();
        requireCurrent(stage);
        if (type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY) {
            if (request.hasOriginalMetaVerifier() && (!tasks.metaTaskAdmissionConfigured()
                    || !request.getOriginalMetaVerifier().equals(tasks.workerExecutionIdentity().toProto())
                    || active != null && active.original().getInvocationId().equals(stage.getInvocationId()))) {
                throw new ControlAdmissionRejectedException();
            }
            return verifyMember(command, request);
        }
        if (active == null) {
            if (type != RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_OBSERVE) {
                throw new IllegalStateException("Original Blob member PUT requires its retained stage owner");
            }
            var absent = LanceBlobStageMemberResult.newBuilder().setInvocationId(stage.getInvocationId())
                    .setRequestSha256(stage.getRequestSha256()).setOrdinal(request.getOrdinal())
                    .setState(LanceBlobStageMemberResult.State.ABSENT).build();
            return RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(Any.pack(absent))
                    .build().toByteArray();
        }
        requireOriginal(active.original(), stage);
        return callMember(command, request, active.catalog());
    }

    // Verification is a separate joined read of only the durable exact
    // provider version. It does not need the live SDK stage after restart.
    private byte[] verifyMember(RuntimeCommand command, LanceBlobStageMemberRequest request)
            throws InvalidProtocolBufferException {
        var stage = request.getStage();
        if (active != null && active.original().getInvocationId().equals(stage.getInvocationId())) {
            requireOriginal(active.original(), stage);
            if (!originalOss(stage)) return callMember(command, request, active.catalog());
        }
        if (allocation == null) throw new ControlAdmissionRejectedException();
        try (var lease = stageLease(stage, OwnerRole.MEMBER_VERIFY, stage.getRequestSha256())) {
            long requested = request.getMember().getSizeBytes();
            long granted = allocation.reserve(requested);
            try {
                if (granted != requested) throw new ControlAdmissionRejectedException();
                return callMember(command, request, lease);
            } finally {
                if (granted > 0) allocation.unreserve(granted);
            }
        }
    }

    private byte[] callMember(RuntimeCommand command, LanceBlobStageMemberRequest request, CatalogControlLease lease)
            throws InvalidProtocolBufferException {
        var stage = request.getStage();
        requireStageScope(stage, lease);
        lease.requireDatasetLocation(stage.getDatasetUri() + "/" + request.getMember().getRelativePath());
        requireCurrent(stage);
        byte[] response = call(command, lease);
        if (response.length == 0 || response.length > NativeDatasetControlService.MAX_REQUEST_BYTES) {
            throw new IllegalStateException("Original Blob member response exceeds its envelope");
        }
        var envelope = RuntimeCommandResponse.parseFrom(response);
        if (envelope.getSuccess()) {
            var member = envelope.getPayload().unpack(LanceBlobStageMemberResult.class);
            LanceBlobStageMemberCodec.requireResult(command.getCommandType(), request, member);
            if (request.hasOriginalMetaVerifier() && member.getState()==LanceBlobStageMemberResult.State.VERIFIED) {
                tasks.recordNativeStageResult(stage,stage.getInvocationId(),5,request.getOrdinal(),member.toByteString());
            } else if (active != null && active.genesis() && stage.getInvocationId().equals(active.original().getInvocationId())
                    && member.getState() != LanceBlobStageMemberResult.State.ABSENT) {
                requireOriginal(active.original(), stage);
                int action = switch (member.getState()) {
                    case ACKNOWLEDGED -> 4;
                    case VERIFIED -> throw new IllegalStateException("GENESIS producer cannot attest independent verification");
                    default -> throw new IllegalStateException("Unexpected joined original member state");
                };
                tasks.recordNativeStageResult(stage, stage.getInvocationId(), action, request.getOrdinal(), member.toByteString());
            }
        } else if (!envelope.hasError()) {
            throw new IllegalStateException("Original Blob member result has no outcome");
        }
        return response;
    }

    /** Independent retained candidate read; no live original stage or member PUT is needed. */
    byte[] observeCandidate(RuntimeCommand command) throws InvalidProtocolBufferException {
        var request = command.getPayload().unpack(LanceBlobCandidateObserveRequest.class);
        LanceBlobCandidateCodec.requireRequest(request);
        var stage = request.getStage();
        requireCurrent(stage);
        if (!request.hasOriginalObserver() || !request.getOriginalObserver().getTargetWorker()
                .equals(tasks.workerExecutionIdentity().toProto())) {
            throw new ControlAdmissionRejectedException();
        }
        claimOriginalObserver(request);
        if (allocation == null) throw new ControlAdmissionRejectedException();
        try (var lease = stageLease(stage, OwnerRole.CANDIDATE_OBSERVER,
                request.getOriginalObserver().getRequestSha256())) {
            requireStageScope(stage, lease);
            for (var member : request.getSelection().getInventory().getMembersList()) {
                lease.requireDatasetLocation(stage.getDatasetUri() + "/" + member.getRelativePath());
            }
            if (request.getSelection().hasAppendBase()) {
                var parent = request.getSelection().getAppendBase().getReceipts();
                lease.requireDatasetLocation(stage.getDatasetUri() + "/" + parent.getManifest().getRelativePath());
                for (var member : parent.getObjectsList()) {
                    lease.requireDatasetLocation(stage.getDatasetUri() + "/" + member.getRelativePath());
                }
                var segmentManifest = request.getSelection().getAppendBase();
                if (segmentManifest.hasSegmentManifest()) {
                    lease.requireDatasetLocation(stage.getDatasetUri() + "/"
                            + segmentManifest.getSegmentManifest().getRelativePath());
                }
            }
            long requested = Math.addExact(request.getSelection().getMetadataBudgetBytes(),
                    LanceBlobCandidateCodec.DECODED_BYTES);
            long granted = allocation.reserve(requested);
            try {
                if (granted != requested) throw new ControlAdmissionRejectedException();
                requireCurrent(stage);
                var response = call(command, lease);
                if (response.length == 0 || response.length > NativeDatasetControlService.MAX_REQUEST_BYTES) {
                    throw new IllegalStateException("Blob candidate observation exceeds its response envelope");
                }
                var envelope = RuntimeCommandResponse.parseFrom(response);
                if (envelope.getSuccess()) {
                    var witness = envelope.getPayload().unpack(LanceBlobCandidateObserveResult.class);
                    LanceBlobCandidateCodec.requireResult(request, witness);
                    if (originalMetaDispatch(stage)) {
                        tasks.recordNativeStageResult(stage, request.getOriginalObserver().getInvocationId(), 9, null, witness.toByteString());
                    }
                } else if (!envelope.hasError()) {
                    throw new IllegalStateException("Blob candidate observation has no outcome");
                }
                requireCurrent(stage);
                return response;
            } finally {
                if (granted > 0) allocation.unreserve(granted);
            }
        }
    }

    /** The real registered process executes each durable one-shot observer at most once.
     * An unresolved call is not a new local grant, even before its original deadline. */
    private synchronized void claimOriginalObserver(LanceBlobCandidateObserveRequest request) {
        long now = System.currentTimeMillis();
        observerDeadlines.entrySet().removeIf(entry -> entry.getValue() <= now);
        if (request.getStage().getDeadlineEpochMs() <= now
                || observerDeadlines.size() >= MAX_RETAINED_OBSERVERS
                || observerDeadlines.putIfAbsent(request.getOriginalObserver().getInvocationId(),
                        request.getStage().getDeadlineEpochMs()) != null) {
            throw new ControlAdmissionRejectedException();
        }
    }

    private static boolean originalOss(LanceBlobStageControlRequest stage) {
        return stage.getDatasetUri().startsWith("oss://");
    }

    private CatalogControlLease stageLease(LanceBlobStageControlRequest stage, OwnerRole role, ByteString owner) {
        if (originalOss(stage)) return catalogs.leaseOriginalOssBlobStage(stage, role, owner);
        return catalogs.leaseControl(stage.getCatalog(), stage.getSecurity(), Optional.empty());
    }

    private static void requireStageScope(LanceBlobStageControlRequest stage, CatalogControlLease lease) {
        lease.requireDatasetLocation(stage.getDatasetUri());
        if (originalOss(stage)) {
            var storage = lease.storageBinding();
            if (!storage.hasQualifiedLanceOssBlobWrite() || storage.hasOrdinaryOssWritePolicy()
                    || storage.hasQualifiedLanceOssBlobRead()
                    || !java.security.MessageDigest.isEqual(stage.getExactRevisionScopeSha256().toByteArray(),
                            storage.getQualifiedLanceOssBlobWrite().getScopeSha256().toByteArray())) {
                throw new IllegalArgumentException("Original OSS Blob stage scope differs from the actual role");
            }
        } else {
            WorkerStorageRevisionScope.requireSource(stage.getDatasetUri(), stage.getExactRevisionScopeSha256(),
                    lease.storageBinding());
        }
    }

    private static long resourceGrant(LanceBlobStageControlRequest request) {
        long input = request.getInput().getAllocation().getMaximumTotalBytes();
        long metadata = request.getInput().getMetadataBytes();
        if (input <= 0 || input > 256 * MIB || metadata < 64 * 1024 || metadata > 8 * MIB
                || request.getInput().getStageBytes() <= 0 || request.getInput().getStageBytes() > 256 * MIB) {
            throw new IllegalArgumentException("Original Blob stage exceeds local resource limits");
        }
        // Explicit aggregate SDK cache and bounded retained-read buffers are
        // held by the original local execution owner until SDK retirement.
        return Math.addExact(Math.addExact(input, metadata), 4 * MIB + 8 * MIB
                + LanceBlobCandidateCodec.DECODED_BYTES);
    }

    private byte[] acknowledgeRetirement(LanceBlobStageControlRequest request) {
        var acknowledged = retirements.acknowledge(request);
        if (acknowledged) genesisRetirements.remove(request.getInvocationId());
        return state(request, acknowledged ? LanceBlobStageControlResult.State.ACKNOWLEDGED
                : LanceBlobStageControlResult.State.ABSENT);
    }

    private static byte[] state(LanceBlobStageControlRequest request, LanceBlobStageControlResult.State state) {
        var result = LanceBlobStageControlResult.newBuilder().setInvocationId(request.getInvocationId())
                .setRequestSha256(request.getRequestSha256()).setState(state).build();
        return RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(Any.pack(result))
                .build().toByteArray();
    }

    private void requireCurrent(LanceBlobStageControlRequest request) {
        tasks.verifyControlEpochForAdmission(request.getControlEpoch());
        tasks.verifyExecutionOwnerForControl(request.getExecutionId(), request.getExecutionOwner());
        if (request.getDeadlineEpochMs() <= System.currentTimeMillis()) throw new ControlDeadlineExceededException();
    }

    private static byte[] call(RuntimeCommand command, CatalogControlLease lease) {
        return NativeRuntime.nativeCommand(0,
                command.toBuilder().addWorkerLocalStorageBindings(lease.storageBinding()).build().toByteArray());
    }

    private static LanceBlobStageControlResult requireResult(RuntimeCommandType type,
            LanceBlobStageControlRequest request, byte[] response) throws InvalidProtocolBufferException {
        if (response.length == 0 || response.length > NativeDatasetControlService.MAX_REQUEST_BYTES) {
            throw new IllegalStateException("Original Blob stage response exceeds its envelope");
        }
        var envelope = RuntimeCommandResponse.parseFrom(response);
        if (!envelope.getSuccess()) {
            if (!envelope.hasError()) throw new IllegalStateException("Original stage result has no outcome");
            return null;
        }
        return LanceBlobStageControlCodec.requireResult(type, request,
                envelope.getPayload().unpack(LanceBlobStageControlResult.class));
    }

    private void release() {
        var original = active;
        active = null;
        try {
            allocation.unreserve(original.bytes());
        } finally {
            original.catalog().close();
        }
    }

    /** Only local shutdown can drain an uncertain stage; this is never routed from HTTP. */
    @Override public synchronized void close() {
        if (active == null) return;
        var command = RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_DRAIN_LOCAL).build();
        try {
            var result = RuntimeCommandResponse.parseFrom(NativeRuntime.nativeCommand(0, command.toByteArray()));
            if (!result.getSuccess()) throw new IllegalStateException("Original Blob stage local drain is unconfirmed");
            release();
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Malformed original Blob stage local drain", malformed);
        }
    }

    private record Active(LanceBlobStageControlRequest original, CatalogControlLease catalog, long bytes, boolean genesis) {}

    static void requireOriginal(LanceBlobStageControlRequest original, LanceBlobStageControlRequest request) {
        if (!original.getExecutionId().equals(request.getExecutionId())
                || !original.getInvocationId().equals(request.getInvocationId())
                || !original.getRequestSha256().equals(request.getRequestSha256())
                || !original.getPublicationIntentSha256().equals(request.getPublicationIntentSha256())
                || !original.getDatasetUri().equals(request.getDatasetUri())
                || !original.getExactRevisionScopeSha256().equals(request.getExactRevisionScopeSha256())
                || original.getClosureProfileValue() != request.getClosureProfileValue()
                || !original.getCatalog().equals(request.getCatalog())
                || !original.getSecurity().equals(request.getSecurity())) {
            throw new IllegalArgumentException("Blob stage command differs from its original local owner");
        }
    }
}
