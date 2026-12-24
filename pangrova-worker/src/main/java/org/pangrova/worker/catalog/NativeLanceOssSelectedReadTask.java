package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract;
import org.pangrova.protocol.catalog.LanceOssSelectedReadQualification;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

import java.util.Objects;

/** Only a previously admitted exact Dataset read may project the immutable Worker-local OSS route. */
@Internal
public final class NativeLanceOssSelectedReadTask {
    private final CurrentOwner owner;
    private final LanceOssSelectedReadQualification qualification;
    private final CapabilityInventory inventory;
    private final String workerId;
    private final java.util.Optional<org.pangrova.protocol.catalog.LanceOssTensorReadQualification> tensor;
    private final java.util.Optional<org.pangrova.protocol.catalog.LanceOssStableMutationQualification> mutation;

    /** Uses the original catalog access and the currently installed independent OSS read proof. */
    public NativeLanceOssSelectedReadTask(CurrentOwner owner, LanceOssSelectedReadQualification qualification,
            CapabilityInventory inventory) {
        this(owner, qualification, inventory, "", java.util.Optional.empty());
    }

    /** Stable targets require an additional independent, live Worker-specific mutation proof. */
    public NativeLanceOssSelectedReadTask(CurrentOwner owner, LanceOssSelectedReadQualification qualification,
            CapabilityInventory inventory, String workerId,
            java.util.Optional<org.pangrova.protocol.catalog.LanceOssStableMutationQualification> mutation) {
        this(owner, qualification, inventory, workerId, mutation, java.util.Optional.empty());
    }

    /**
     * Uses the installed exact source-reader qualification and independently enrolled optional roles.
     *
     * @param owner current Worker execution owner
     * @param qualification installed original selected source-reader role
     * @param inventory Worker capabilities
     * @param workerId declared Worker identity
     * @param mutation optional independent mutation role
     * @param tensor optional independent public tensor read role
     */
    public NativeLanceOssSelectedReadTask(CurrentOwner owner, LanceOssSelectedReadQualification qualification,
            CapabilityInventory inventory, String workerId,
            java.util.Optional<org.pangrova.protocol.catalog.LanceOssStableMutationQualification> mutation,
            java.util.Optional<org.pangrova.protocol.catalog.LanceOssTensorReadQualification> tensor) {
        this.tensor = Objects.requireNonNull(tensor);
        tensor.ifPresent(role -> {
            if (!role.selected().equals(qualification)) {
                throw new IllegalArgumentException("OSS tensor source differs from installed selected role");
            }
        });
        this.workerId = Objects.requireNonNull(workerId);
        this.mutation = Objects.requireNonNull(mutation);
        this.owner = Objects.requireNonNull(owner);
        this.qualification = Objects.requireNonNull(qualification);
        this.inventory = Objects.requireNonNull(inventory).toBuilder().build();
        qualification.requireInventory(this.inventory);
        var installed = NativeCapabilityLoader.loadInventory().inventory();
        if (!installed.toBuilder().clearModels().build().equals(this.inventory.toBuilder().clearModels().build())) {
            throw new IllegalStateException("Original Lance OSS Dataset read requires its installed Native inventory");
        }
    }

    /** Decorates only the exact admitted read with its Worker-local storage binding. */
    public TaskRequest prepare(TaskRequest original, WorkerCatalogRuntime catalogs) {
        CanonicalTaskRequests.validateForAdmission(original);
        requireOwner(original);
        if (original.getSplitsCount() == 0) {
            throw new IllegalArgumentException("Original OSS read requires a non-empty selected partition");
        }
        var split = original.getSplits(0);
        boolean stable = LanceOssSelectedPartitionContract.isStableTarget(split);
        boolean typed = original.hasLanceOssTensorSnapshot();
        var selected = typed ? LanceOssSelectedPartitionContract.requireTensorStage(original)
                : stable ? LanceOssSelectedPartitionContract.requireStableTarget(original)
                : LanceOssSelectedPartitionContract.requirePage(original).source();
        if (typed) {
            var role = tensor.orElseThrow(() ->
                    new SecurityException("Original OSS tensor READ has no independent release"));
            var identity = owner.workerExecutionIdentity();
            var witness = new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(
                    workerId, identity.admissionDomainId(), identity.incarnationId(),
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(inventory.toByteArray()));
            role.requireDeclaredWorker(selected, split.getCatalog(), witness);
            if (!ByteString.copyFrom(java.util.HexFormat.of().parseHex(role.acceptanceSha256()))
                    .equals(original.getLanceOssTensorSnapshot().getTensorAcceptanceSha256())) {
                throw new SecurityException("OSS tensor READ differs from installed evidence");
            }
        }
        if (catalogs == null || !qualification.supports(selected, split.getCatalog(),
                owner.workerExecutionIdentity(), inventory)
                || stable && mutation.filter(role -> role.supportsTarget(selected, split.getCatalog(),
                        workerId, owner.workerExecutionIdentity(), inventory)).isEmpty()) {
            throw new IllegalStateException("Original Worker is not qualified for this exact Lance OSS Dataset");
        }
        var accepted = split.getFileDetail().getScanPartition().getAcceptedSnapshot();
        var digest = ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(original));
        try (var lease = catalogs.leaseQualifiedOssSelectedTask(accepted, original.getSecurity(), digest)) {
            lease.requireDatasetLocation(selected.datasetUri());
            requireOwner(original);
            var storage = lease.storageBinding();
            if (typed) {
                // A network request cannot populate local storage. Only the verified Worker writes this marker.
                storage = storage.toBuilder().setQualifiedLanceOssSelectedRead(
                        storage.getQualifiedLanceOssSelectedRead().toBuilder()
                                .setTensorAcceptanceSha256(
                                        original.getLanceOssTensorSnapshot().getTensorAcceptanceSha256())).build();
            }
            return original.toBuilder().addWorkerLocalStorageBindings(storage).build();
        }
    }

    /** The same actual qualified OSS source reader, with the independently enrolled P2 role. */
    public TaskRequest prepareExtent(TaskRequest original, WorkerCatalogRuntime catalogs,
            NativeRetainedBlobResultQualification.ExtentEnrollment extent) {
        CanonicalTaskRequests.validateForAdmission(original);
        requireOwner(original);
        var selected = org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec.requireTask(original);
        var first = original.getSplits(0);
        var partition = first.getFileDetail().getScanPartition();
        extent.requireSource(partition.getAcceptedSnapshot(), partition.getExactReadReceipts().getExtentRoleSha256());
        if (catalogs == null || !selected.datasetUri().startsWith("oss://")
                || !qualification.supports(selected, first.getCatalog(), owner.workerExecutionIdentity(), inventory)) {
            throw new IllegalStateException("Original Worker lacks its exact typed OSS source read role");
        }
        var digest = ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(original));
        try (var lease = catalogs.leaseQualifiedOssSelectedTask(
                partition.getAcceptedSnapshot(), original.getSecurity(), digest)) {
            lease.requireDatasetLocation(selected.datasetUri());
            for (var split : original.getSplitsList()) {
                var exact = split.getFileDetail().getScanPartition();
                var receipts = org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec.requireSelected(exact);
                requireExtentOssTaskLease(exact.getAcceptedSnapshot(), lease.storageBinding(), digest);
                lease.requireDatasetLocation(receipts.manifest().uri());
                receipts.objects().forEach(object -> lease.requireDatasetLocation(object.uri()));
            }
            requireOwner(original);
            return original.toBuilder().addWorkerLocalStorageBindings(lease.storageBinding()).build();
        }
    }

    /** The dedicated OSS route supplies the actual task/scope evidence; generic S3 verification is not applicable. */
    static void requireExtentOssTaskLease(org.pangrova.protocol.v2.AcceptedSourceSnapshotRef source,
            org.pangrova.protocol.v2.ObjectStoreExecutionBinding storage, ByteString taskSha256) {
        var original = storage.getQualifiedLanceOssSelectedRead();
        if (source.getClosureProfileValue() != 2 || !source.getDatasetUri().startsWith("oss://")
                || !source.hasCatalog() || !source.getCatalog().equals(storage.getCatalog())
                || !source.getTenantId().equals(storage.getTenantId()) || !storage.hasOss() || storage.hasS3()
                || !storage.hasQualifiedLanceOssSelectedRead() || storage.hasOrdinaryOssWritePolicy()
                || storage.hasQualifiedLanceOssBlobRead() || storage.hasQualifiedLanceOssBlobWrite()
                || !original.getTensorAcceptanceSha256().isEmpty()
                || taskSha256.size() != 32 || !taskSha256.equals(original.getTaskSha256())
                || source.getExactRevisionScopeSha256().size() != 32
                || !source.getExactRevisionScopeSha256().equals(original.getScopeSha256())) {
            throw new SecurityException("Original typed OSS extent differs from its exact selected task lease");
        }
    }

    private void requireOwner(TaskRequest original) {
        var attempt = original.getAttempt();
        if (!owner.workerExecutionIdentity().toProto().equals(attempt.getWorkerExecutionIdentity())
                || original.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Original Lance OSS Dataset read no longer belongs to this Worker");
        }
        owner.verifyCurrentOwner(attempt);
    }
}
