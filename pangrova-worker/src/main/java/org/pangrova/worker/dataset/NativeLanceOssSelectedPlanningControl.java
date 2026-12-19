package org.pangrova.worker.dataset;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.LanceOssSelectedReadQualification;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeRetainedManifestScan;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadRequest;
import org.pangrova.protocol.v2.DatasetScanPartitionsRequest;
import org.pangrova.protocol.v2.LanceOssSelectedPartitionPlanOwner;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.worker.catalog.CatalogControlLease;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.task.TaskManager;

import java.util.Objects;

/** Original selected Dataset metadata on the separately enrolled read-only Worker. */
public final class NativeLanceOssSelectedPlanningControl {
    private final String workerId;
    private final NativeDatasetTaskAuthority tasks;
    private final LanceOssSelectedReadQualification qualification;
    private final CapabilityInventory inventory;

    /** Uses the existing Worker task authority and independent selected-partition release. */
    public NativeLanceOssSelectedPlanningControl(String workerId, TaskManager tasks,
            LanceOssSelectedReadQualification qualification, CapabilityInventory inventory) {
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("Original OSS Dataset read requires Worker registration");
        }
        this.workerId = workerId;
        this.tasks = new NativeDatasetTaskAuthority(tasks);
        this.qualification = Objects.requireNonNull(qualification);
        this.inventory = Objects.requireNonNull(inventory);
        qualification.requireInventory(inventory);
        var loaded = NativeCapabilityLoader.loadInventory().inventory();
        if (!loaded.toBuilder().clearModels().build().equals(inventory.toBuilder().clearModels().build())) {
            throw new IllegalStateException("Original OSS Dataset read requires its actual Native inventory");
        }
    }

    static boolean isOriginal(RuntimeCommand command) throws InvalidProtocolBufferException {
        return switch (command.getCommandType()) {
            case RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS -> command.getPayload()
                    .unpack(DatasetScanPartitionsRequest.class).hasOriginalOssSelectedOwner();
            case RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ -> command.getPayload()
                    .unpack(DatasetPlanPartitionReadRequest.class).hasOriginalOssSelectedOwner();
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
            case RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS -> {
                var request = command.getPayload().unpack(DatasetScanPartitionsRequest.class);
                var snapshot = NativeRetainedManifestScan.requireQualifiedOssSelectedMode(request);
                yield execute(request, request.getAcceptedSnapshot(), snapshot, request.getSecurity(),
                        request.getOriginalOssSelectedOwner(), request.getMetadataBudgetBytes(),
                        request.getDeadlineEpochMs(), catalogs, joined);
            }
            case RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ -> {
                var request = command.getPayload().unpack(DatasetPlanPartitionReadRequest.class);
                var snapshot = NativeDatasetReadPlanCodec.requireQualifiedOssSelectedRequest(request);
                yield execute(request, request.getManifestPartition().getAcceptedSnapshot(), snapshot,
                        request.getSecurity(), request.getOriginalOssSelectedOwner(), request.getMetadataBudgetBytes(),
                        request.getDeadlineEpochMs(), catalogs, joined);
            }
            default -> throw new IllegalArgumentException("Expected original OSS Dataset metadata");
        };
    }

    private byte[] execute(Message request, AcceptedSourceSnapshotRef accepted, AcceptedSourceSnapshot snapshot,
            SecurityContext security, LanceOssSelectedPartitionPlanOwner owner, long memory, long deadline,
            WorkerCatalogRuntime catalogs, JoinedExecution joined)
            throws InvalidProtocolBufferException {
        requireCurrent(owner, deadline);
        if (!qualification.supports(snapshot, accepted.getCatalog(), tasks.workerExecutionIdentity(), inventory)) {
            throw new IllegalStateException("Worker lacks the exact OSS Dataset metadata cohort");
        }
        var digest = ByteString.copyFrom(Sha256Digests.sha256().digest(request.toByteArray()));
        try (var lease = catalogs.leaseQualifiedOssSelectedMetadata(accepted, security, digest)) {
            var result = joined.execute(lease, memory, deadline);
            requireCurrent(owner, deadline);
            return result;
        }
    }

    private void requireCurrent(LanceOssSelectedPartitionPlanOwner owner, long deadline) {
        if (!workerId.equals(owner.getWorkerId())
                || !tasks.workerExecutionIdentity().toProto().equals(owner.getWorker())
                || System.currentTimeMillis() >= deadline) {
            throw new IllegalArgumentException("Original OSS Dataset metadata owner is no longer current");
        }
        tasks.verifyControlEpochForAdmission(owner.getControlEpoch());
        tasks.verifyExecutionOwnerForControl(owner.getExecutionId(), owner.getExecutionOwner());
    }
}
