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

    /** Uses the original catalog access and the currently installed independent OSS read proof. */
    public NativeLanceOssSelectedReadTask(CurrentOwner owner, LanceOssSelectedReadQualification qualification,
            CapabilityInventory inventory) {
        this.owner = Objects.requireNonNull(owner);
        this.qualification = Objects.requireNonNull(qualification);
        this.inventory = Objects.requireNonNull(inventory);
        qualification.requireInventory(inventory);
        var installed = NativeCapabilityLoader.loadInventory().inventory();
        if (!installed.toBuilder().clearModels().build().equals(inventory.toBuilder().clearModels().build())) {
            throw new IllegalStateException("Original Lance OSS Dataset read requires its installed Native inventory");
        }
    }

    /** Decorates only the exact admitted read with its Worker-local storage binding. */
    public TaskRequest prepare(TaskRequest original, WorkerCatalogRuntime catalogs) {
        CanonicalTaskRequests.validateForAdmission(original);
        var selected = LanceOssSelectedPartitionContract.requirePage(original);
        requireOwner(original);
        var split = original.getSplits(0);
        if (catalogs == null || !qualification.supports(selected.source(), split.getCatalog(),
                owner.workerExecutionIdentity(), inventory)) {
            throw new IllegalStateException("Original Worker is not qualified for this exact Lance OSS Dataset");
        }
        var accepted = split.getFileDetail().getScanPartition().getAcceptedSnapshot();
        var digest = ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(original));
        try (var lease = catalogs.leaseQualifiedOssSelectedTask(accepted, original.getSecurity(), digest)) {
            lease.requireDatasetLocation(selected.source().datasetUri());
            requireOwner(original);
            return original.toBuilder().addWorkerLocalStorageBindings(lease.storageBinding()).build();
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
