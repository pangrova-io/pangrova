package org.pangrova.worker.dataset;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.protocol.catalog.LanceBlobStageControlCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.worker.catalog.CatalogControlLease;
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
    private final TaskManager tasks;
    private final WorkerCatalogRuntime catalogs;
    private final AllocationListener allocation;
    private Active active;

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
        if (active == null) {
            // No original local ownership is known. This is never drain or
            // publication proof, and cannot authorize another PREPARE.
            var absent = LanceBlobStageControlResult.newBuilder().setInvocationId(request.getInvocationId())
                    .setRequestSha256(request.getRequestSha256())
                    .setState(LanceBlobStageControlResult.State.ABSENT).build();
            return RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(Any.pack(absent))
                    .build().toByteArray();
        }
        active.requireOriginal(request);
        requireCurrent(request);
        byte[] response = call(command, active.catalog());
        var result = requireResult(command.getCommandType(), request, response);
        if (result != null && result.getState() == LanceBlobStageControlResult.State.RETIRED) release();
        return response;
    }

    private byte[] prepare(RuntimeCommand command, LanceBlobStageControlRequest request)
            throws InvalidProtocolBufferException {
        if (active != null || allocation == null) throw new ControlAdmissionRejectedException();
        long input = request.getInput().getAllocation().getMaximumTotalBytes();
        long metadata = request.getInput().getMetadataBytes();
        if (input <= 0 || input > 256 * MIB || metadata < 64 * 1024 || metadata > 8 * MIB
                || request.getInput().getStageBytes() <= 0 || request.getInput().getStageBytes() > 256 * MIB) {
            throw new IllegalArgumentException("Original Blob stage exceeds local resource limits");
        }
        long requested = Math.addExact(input, metadata);
        CatalogControlLease lease = catalogs.leaseControl(
                request.getCatalog(), request.getSecurity(), Optional.empty());
        long granted = 0;
        boolean entered = false;
        try {
            for (var winner : request.getInput().getWinnersList()) {
                var authority = winner.getIssuedTask().getStorageAuthority();
                ArtifactStorageAuthorityContract.validate(authority);
                if (!authority.getCatalog().equals(request.getCatalog())) {
                    throw new IllegalArgumentException("Original input differs from its catalog deployment");
                }
                lease.requireDatasetLocation(authority.getRootUri());
                WorkerStorageRevisionScope.require(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                        authority.getRootUri(), authority.getExactRevisionScopeSha256(), lease.storageBinding());
                for (var object : winner.getObjectsList()) lease.requireDatasetLocation(object.getOpaqueUri());
            }
            requireCurrent(request);
            granted = allocation.reserve(requested);
            if (granted != requested) throw new ControlAdmissionRejectedException();
            requireCurrent(request);
            active = new Active(request.toBuilder().clearInput().build(), lease, granted);
            // Any entered outcome retains the original owner until explicit
            // local retirement or process drain. Never repeat SDK prepare.
            entered = true;
            byte[] response = call(command, lease);
            requireResult(command.getCommandType(), request, response);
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

    private record Active(LanceBlobStageControlRequest original, CatalogControlLease catalog, long bytes) {
        void requireOriginal(LanceBlobStageControlRequest request) {
            if (!original.getExecutionId().equals(request.getExecutionId())
                    || !original.getInvocationId().equals(request.getInvocationId())
                    || !original.getRequestSha256().equals(request.getRequestSha256())
                    || !original.getPublicationIntentSha256().equals(request.getPublicationIntentSha256())
                    || !original.getCatalog().equals(request.getCatalog())
                    || !original.getSecurity().equals(request.getSecurity())) {
                throw new IllegalArgumentException("Blob stage command differs from its original local owner");
            }
        }
    }
}
