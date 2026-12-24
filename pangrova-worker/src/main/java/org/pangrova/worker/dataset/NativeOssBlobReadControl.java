package org.pangrova.worker.dataset;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeLanceBlobCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadRequest;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceBlobExtentProofRequest;
import org.pangrova.protocol.v2.LanceBlobPlanRequest;
import org.pangrova.protocol.v2.LanceBlobReadRequest;
import org.pangrova.protocol.v2.LanceOssBlobReadTarget;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.worker.catalog.CatalogControlLease;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.task.TaskManager;

import java.util.Objects;

/** Explicit original accepted-source read role; normal Worker bootstrap never installs it by default. */
public final class NativeOssBlobReadControl {
    private final String workerId;
    private final NativeDatasetTaskAuthority taskAuthority;

    /** The Worker supplies its actual registered identity, not request-declared registration. */
    public NativeOssBlobReadControl(String workerId, TaskManager tasks,
            org.pangrova.protocol.catalog.LanceOssBlobReadQualification qualification,
            org.pangrova.protocol.v2.CapabilityInventory actualInventory) {
        Objects.requireNonNull(qualification).requireInventory(actualInventory);
        var nativeInventory = org.pangrova.worker.jni.NativeCapabilityLoader.loadInventory().inventory();
        if (!nativeInventory.toBuilder().clearModels().build()
                .equals(actualInventory.toBuilder().clearModels().build())) {
            throw new IllegalStateException("Original OSS retained read requires its actual Native inventory");
        }
        this.workerId = Objects.requireNonNull(workerId);
        this.taskAuthority = new NativeDatasetTaskAuthority(tasks);
        if (workerId.isBlank()) throw new IllegalArgumentException("Original OSS read requires Worker registration");
    }

    static boolean isOriginal(RuntimeCommand command) throws InvalidProtocolBufferException {
        return switch (command.getCommandType()) {
            case RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS -> command.getPayload()
                    .unpack(org.pangrova.protocol.v2.DatasetScanPartitionsRequest.class).hasOriginalOssBlobOwner();
            case RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ -> command.getPayload()
                    .unpack(DatasetPlanPartitionReadRequest.class).hasOriginalOssBlobOwner();
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF -> command.getPayload()
                    .unpack(LanceBlobExtentProofRequest.class).hasOriginalOssBlobTarget();
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_PLAN -> command.getPayload()
                    .unpack(LanceBlobPlanRequest.class).hasOriginalOssBlobTarget();
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_READ -> command.getPayload()
                    .unpack(LanceBlobReadRequest.class).hasOriginalOssBlobTarget();
            default -> false;
        };
    }

    @FunctionalInterface
    interface JoinedExecution {
        byte[] execute(CatalogControlLease lease, long memoryBytes, long deadline)
                throws InvalidProtocolBufferException;
    }

    byte[] execute(RuntimeCommand command, WorkerCatalogRuntime catalogs, JoinedExecution joined)
            throws InvalidProtocolBufferException {
        return switch (command.getCommandType()) {
            case RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS -> scan(
                    command.getPayload().unpack(org.pangrova.protocol.v2.DatasetScanPartitionsRequest.class),
                    catalogs, joined);
            case RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ -> manifest(
                    command.getPayload().unpack(DatasetPlanPartitionReadRequest.class), catalogs, joined);
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF -> proof(
                    command.getPayload().unpack(LanceBlobExtentProofRequest.class), catalogs, joined);
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_PLAN -> plan(
                    command.getPayload().unpack(LanceBlobPlanRequest.class), catalogs, joined);
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_READ -> read(
                    command.getPayload().unpack(LanceBlobReadRequest.class), catalogs, joined);
            default -> throw new IllegalArgumentException("Expected original OSS Blob read command");
        };
    }

    private byte[] scan(org.pangrova.protocol.v2.DatasetScanPartitionsRequest request,
            WorkerCatalogRuntime catalogs, JoinedExecution joined) throws InvalidProtocolBufferException {
        org.pangrova.protocol.catalog.NativeRetainedManifestScan.requireQualifiedOssBlobMode(request);
        var owner = request.getOriginalOssBlobOwner();
        requireCurrent(owner.getTarget(), owner.getExecutionId(), owner.getExecutionOwner(),
                owner.getControlEpoch(), request.getDeadlineEpochMs());
        var result = execute(request, request.getAcceptedSnapshot(), request.getSecurity(),
                request.getMetadataBudgetBytes(), request.getDeadlineEpochMs(), catalogs, joined);
        requireCurrent(owner.getTarget(), owner.getExecutionId(), owner.getExecutionOwner(),
                owner.getControlEpoch(), request.getDeadlineEpochMs());
        return result;
    }

    private byte[] manifest(DatasetPlanPartitionReadRequest request, WorkerCatalogRuntime catalogs,
            JoinedExecution joined) throws InvalidProtocolBufferException {
        NativeDatasetReadPlanCodec.requireQualifiedOssBlobRequest(request);
        var owner = request.getOriginalOssBlobOwner();
        requireCurrent(owner.getTarget(), owner.getExecutionId(), owner.getExecutionOwner(),
                owner.getControlEpoch(), request.getDeadlineEpochMs());
        var result = execute(request, request.getManifestPartition().getAcceptedSnapshot(), request.getSecurity(),
                request.getMetadataBudgetBytes(), request.getDeadlineEpochMs(), catalogs, joined);
        requireCurrent(owner.getTarget(), owner.getExecutionId(), owner.getExecutionOwner(),
                owner.getControlEpoch(), request.getDeadlineEpochMs());
        return result;
    }

    private byte[] proof(LanceBlobExtentProofRequest request, WorkerCatalogRuntime catalogs, JoinedExecution joined)
            throws InvalidProtocolBufferException {
        NativeLanceBlobCodec.requireExtentProofRequest(request, true);
        requireCurrent(request.getOriginalOssBlobTarget(), request.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs());
        var result = execute(request, request.getCurrent().getSnapshot(), request.getSecurity(),
                NativeLanceBlobCodec.MAX_METADATA_BYTES, request.getDeadlineEpochMs(), catalogs, joined);
        requireCurrent(request.getOriginalOssBlobTarget(), request.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs());
        return result;
    }

    private byte[] plan(LanceBlobPlanRequest request, WorkerCatalogRuntime catalogs, JoinedExecution joined)
            throws InvalidProtocolBufferException {
        if (request.getSelection().getClosureProfileValue() == 2) {
            NativeLanceBlobCodec.requireExtentPlanRequest(request, true);
        } else {
            NativeLanceBlobCodec.requireQualifiedOssRequest(request);
        }
        requireCurrent(request.getOriginalOssBlobTarget(), request.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs());
        var selection = request.getSelection();
        var result = execute(request, selection.getAcceptedSnapshot(), request.getSecurity(),
                Math.addExact(selection.getMetadataBudgetBytes(), selection.getDecodedByteBudget()),
                request.getDeadlineEpochMs(), catalogs, joined);
        requireCurrent(request.getOriginalOssBlobTarget(), request.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs());
        return result;
    }

    private byte[] read(LanceBlobReadRequest request, WorkerCatalogRuntime catalogs, JoinedExecution joined)
            throws InvalidProtocolBufferException {
        if (request.getSelection().getClosureProfileValue() == 2) {
            NativeLanceBlobCodec.requireExtentReadRequest(request, true);
        } else {
            NativeLanceBlobCodec.requireQualifiedOssRequest(request);
        }
        requireCurrent(request.getOriginalOssBlobTarget(), request.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs());
        var selection = request.getSelection();
        var result = execute(request, selection.getAcceptedSnapshot(), request.getSecurity(),
                Math.addExact(selection.getMetadataBudgetBytes(), selection.getDecodedByteBudget()),
                request.getDeadlineEpochMs(), catalogs, joined);
        requireCurrent(request.getOriginalOssBlobTarget(), request.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs());
        return result;
    }

    private void requireCurrent(LanceOssBlobReadTarget target, String execution, ExecutionOwnerIdentity owner,
            long epoch, long deadline) {
        if (!workerId.equals(target.getWorkerId())
                || !taskAuthority.workerExecutionIdentity().toProto().equals(target.getWorker())
                || System.currentTimeMillis() >= deadline) {
            throw new IllegalArgumentException("Original OSS Blob differs from current registered read owner");
        }
        taskAuthority.verifyControlEpochForAdmission(epoch);
        taskAuthority.verifyExecutionOwnerForControl(execution, owner);
    }

    private static byte[] execute(Message request, AcceptedSourceSnapshotRef accepted, SecurityContext security,
            long memory, long deadline, WorkerCatalogRuntime catalogs, JoinedExecution joined)
            throws InvalidProtocolBufferException {
        var digest = ByteString.copyFrom(Sha256Digests.sha256().digest(request.toByteArray()));
        try (var lease = catalogs.leaseQualifiedOssBlobRead(accepted, security, digest)) {
            return joined.execute(lease, memory, deadline);
        }
    }
}
