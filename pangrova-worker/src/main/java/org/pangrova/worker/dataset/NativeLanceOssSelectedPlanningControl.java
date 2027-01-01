package org.pangrova.worker.dataset;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.LanceOssSelectedReadQualification;
import org.pangrova.protocol.catalog.LanceOssStableMutationQualification;
import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.pangrova.protocol.catalog.enums.LanceScalarIndexIdentityMode;
import org.pangrova.protocol.catalog.NativeDatasetMutationCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeRetainedManifestScan;
import org.pangrova.protocol.catalog.NativeRowDeletionObservationCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadRequest;
import org.pangrova.protocol.v2.DatasetScanPartitionsRequest;
import org.pangrova.protocol.v2.LanceOssSelectedPartitionPlanOwner;
import org.pangrova.protocol.v2.ObserveRowDeletionRequest;
import org.pangrova.protocol.v2.PrepareRowDeleteRequest;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.worker.catalog.CatalogControlLease;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.task.TaskManager;

import java.util.Objects;
import java.util.Optional;

/** Original selected Dataset metadata on the separately enrolled read-only Worker. */
public final class NativeLanceOssSelectedPlanningControl {
    private final String workerId;
    private final NativeDatasetTaskAuthority tasks;
    private final Optional<LanceOssSelectedReadQualification> qualification;
    private final CapabilityInventory inventory;
    private final Optional<LanceOssStableMutationQualification> mutations;
    private final Optional<org.pangrova.protocol.catalog.LanceScalarIndexWorkerQualification> scalar;
    private final Optional<NativeScalarIndexControl.OriginalProof> scalarProof;
    private final boolean scalarManifestReader;

    /** Uses the existing Worker task authority and independent selected-partition release. */
    public NativeLanceOssSelectedPlanningControl(String workerId, TaskManager tasks,
            Optional<LanceOssSelectedReadQualification> qualification, CapabilityInventory inventory,
            Optional<LanceOssStableMutationQualification> mutations,
            Optional<org.pangrova.protocol.catalog.LanceScalarIndexWorkerQualification> scalar,
            Optional<NativeScalarIndexControl.OriginalProof> scalarProof,
            Optional<org.pangrova.protocol.catalog.LanceScalarIndexReadQualification> scalarReader) {
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("Original OSS Dataset read requires Worker registration");
        }
        this.workerId = workerId;
        this.tasks = new NativeDatasetTaskAuthority(tasks);
        this.qualification = Objects.requireNonNull(qualification);
        this.inventory = Objects.requireNonNull(inventory);
        this.mutations = Objects.requireNonNull(mutations);
        this.scalar = Objects.requireNonNull(scalar);
        this.scalarProof = Objects.requireNonNull(scalarProof);
        scalarReader.ifPresent(role -> {
            if (role.profile() != org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile.OSS_SINGLE) {
                throw new IllegalArgumentException("Expected an independent OSS scalar manifest reader");
            }
            role.requireInventory(inventory);
        });
        scalarManifestReader = scalarReader.isPresent();
        if (qualification.isEmpty() && scalar.isEmpty() && !scalarManifestReader) {
            throw new IllegalArgumentException("Missing OSS metadata role");
        }
        qualification.ifPresent(role -> role.requireInventory(inventory));
        scalar.ifPresent(role -> role.requireInventory(inventory));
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
            case RUNTIME_COMMAND_TYPE_PREPARE_ROW_DELETE -> command.getPayload()
                    .unpack(PrepareRowDeleteRequest.class).getDatasetUri().startsWith("oss://");
            case RUNTIME_COMMAND_TYPE_OBSERVE_ROW_DELETION -> command.getPayload()
                    .unpack(ObserveRowDeletionRequest.class).getPreparation().getDatasetUri().startsWith("oss://");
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
                if (request.getIncludeOriginalFields() && !command.equals(scalarCommand(request))) {
                    throw new SecurityException("Noncanonical OSS B-tree observer command");
                }
                var snapshot = NativeRetainedManifestScan.requireQualifiedOssSelectedMode(request);
                long memory = request.getMetadataBudgetBytes();
                if (request.hasDeleteSelection()) {
                    requireDeletion(snapshot, request.getAcceptedSnapshot());
                    memory = Math.addExact(memory, NativeDatasetMutationCodec.MAX_METADATA_BYTES);
                }
                yield execute(request, request.getAcceptedSnapshot(), snapshot, request.getSecurity(),
                        request.getOriginalOssSelectedOwner(), memory,
                        request.getDeadlineEpochMs(), catalogs, joined);
            }
            case RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ -> {
                var request = command.getPayload().unpack(DatasetPlanPartitionReadRequest.class);
                var snapshot = NativeDatasetReadPlanCodec.requireQualifiedOssSelectedRequest(request);
                yield execute(request, request.getManifestPartition().getAcceptedSnapshot(), snapshot,
                        request.getSecurity(), request.getOriginalOssSelectedOwner(), request.getMetadataBudgetBytes(),
                        request.getDeadlineEpochMs(), catalogs, joined);
            }
            case RUNTIME_COMMAND_TYPE_PREPARE_ROW_DELETE -> {
                var request = command.getPayload().unpack(PrepareRowDeleteRequest.class);
                yield delete(request, request, NativeDatasetMutationCodec.requireRequest(request),
                        request.getExecutionOwner(), request.getControlEpoch(), request.getDeadlineEpochMs(),
                        catalogs, joined);
            }
            case RUNTIME_COMMAND_TYPE_OBSERVE_ROW_DELETION -> {
                var request = command.getPayload().unpack(ObserveRowDeletionRequest.class);
                yield delete(request, request.getPreparation(),
                        NativeRowDeletionObservationCodec.requireRequest(request),
                        request.getExecutionOwner(), request.getControlEpoch(), request.getDeadlineEpochMs(),
                        catalogs, joined);
            }
            default -> throw new IllegalArgumentException("Expected original OSS Dataset metadata");
        };
    }

    private void requireDeletion(AcceptedSourceSnapshot snapshot, AcceptedSourceSnapshotRef accepted) {
        if (mutations.filter(grant -> grant.supportsDeletion(snapshot, accepted.getCatalog(), workerId,
                tasks.workerExecutionIdentity(), inventory)).isEmpty()) {
            throw new IllegalStateException("Worker lacks the signed original OSS DELETE cohort");
        }
    }

    private byte[] delete(Message request, PrepareRowDeleteRequest original, AcceptedSourceSnapshot snapshot,
            org.pangrova.protocol.v2.ExecutionOwnerIdentity owner, long epoch, long deadline,
            WorkerCatalogRuntime catalogs, JoinedExecution joined) throws InvalidProtocolBufferException {
        var source = original.getSource();
        var accepted = source.getAcceptedSnapshot();
        requireDeletion(snapshot, accepted);
        var local = LanceOssSelectedPartitionPlanOwner.newBuilder().setExecutionId(original.getExecutionId())
                .setExecutionOwner(owner).setControlEpoch(epoch).setWorkerId(workerId)
                .setWorker(tasks.workerExecutionIdentity().toProto()).build();
        return execute(request, accepted, snapshot, original.getSecurity(), local,
                Math.addExact(source.getMetadataBudgetBytes(), source.getDecodedByteBudget()), deadline,
                catalogs, joined);
    }

    private byte[] execute(Message request, AcceptedSourceSnapshotRef accepted, AcceptedSourceSnapshot snapshot,
            SecurityContext security, LanceOssSelectedPartitionPlanOwner owner, long memory, long deadline,
            WorkerCatalogRuntime catalogs, JoinedExecution joined)
            throws InvalidProtocolBufferException {
        requireTarget(owner, deadline);
        if (request instanceof DatasetScanPartitionsRequest scan && scan.getIncludeOriginalFields()) {
            var role = scalar.orElseThrow(() -> new IllegalStateException("No signed scalar schema observer"));
            if (role.provider() != org.pangrova.common.enums.StorageType.OSS || role.segments() != 1
                    || role.role() != LanceIndexQualificationRole.INDEPENDENT_OBSERVE
                    || role.mode() != LanceScalarIndexIdentityMode.RESERVED) {
                throw new IllegalStateException("Scalar schema observation differs from its signed role");
            }
            var command = scalarCommand(scan);
            tasks.confirmOriginalCommand(() -> scalarProof.orElseThrow().requireOriginal(command, deadline),
                    deadline, owner.getControlEpoch());
        } else if (!allowsScalarManifest(request)
                && qualification.filter(role -> role.supports(snapshot, accepted.getCatalog(),
                tasks.workerExecutionIdentity(), inventory)).isEmpty()) {
            throw new IllegalStateException("Worker lacks the exact OSS Dataset metadata cohort");
        }
        requireCurrent(owner, deadline);
        var digest = ByteString.copyFrom(Sha256Digests.sha256().digest(request.toByteArray()));
        try (var lease = catalogs.leaseQualifiedOssSelectedMetadata(accepted, security, digest)) {
            var result = joined.execute(lease, memory, deadline);
            requireCurrent(owner, deadline);
            return result;
        }
    }

    private static RuntimeCommand scalarCommand(DatasetScanPartitionsRequest scan) {
        return RuntimeCommand.newBuilder().setProtocol(
                org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS)
                .setPayload(com.google.protobuf.Any.pack(scan)).build();
    }

    private boolean allowsScalarManifest(Message request) {
        return scalarManifestReader && request instanceof DatasetScanPartitionsRequest scan
                && scan.hasOriginalOssSelectedOwner() && scan.hasRetainedManifest()
                && !scan.getIncludeOriginalFields() && scan.getOriginalSchemaAuthorizationScope().isEmpty()
                && !scan.hasDeleteSelection() && !scan.hasOriginalOssBlobLocation() && !scan.hasOriginalOssBlobOwner();
    }

    private void requireTarget(LanceOssSelectedPartitionPlanOwner owner, long deadline) {
        if (!workerId.equals(owner.getWorkerId())
                || !tasks.workerExecutionIdentity().toProto().equals(owner.getWorker())
                || System.currentTimeMillis() >= deadline) {
            throw new IllegalArgumentException("Original OSS Dataset metadata owner is no longer current");
        }
    }

    private void requireCurrent(LanceOssSelectedPartitionPlanOwner owner, long deadline) {
        requireTarget(owner, deadline);
        tasks.verifyControlEpochForAdmission(owner.getControlEpoch());
        tasks.verifyExecutionOwnerForControl(owner.getExecutionId(), owner.getExecutionOwner());
    }
}
