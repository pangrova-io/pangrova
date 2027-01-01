package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.ExternalLanceReadQualification;
import org.pangrova.protocol.rest.task.ValidatedTaskSubmission;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.QualifiedExternalLanceRead;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.task.admission.TaskAdmissionAuthority;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

import java.util.Objects;

/** Rechecks original issuance and V241 membership before lending the exact OSS reader its credentials. */
@Internal
public final class NativeExternalLanceRead {
    private final CurrentOwner owner;
    private final ExternalLanceReadQualification role;
    private final TaskAdmissionAuthority.ExternalLance proof;

    /** Only the original qualified registered process can install this reader. */
    public NativeExternalLanceRead(CurrentOwner owner, ExternalLanceReadQualification role,
            CapabilityInventory registered, TaskAdmissionAuthority.ExternalLance proof) {
        this.owner = Objects.requireNonNull(owner);
        this.role = Objects.requireNonNull(role);
        this.proof = Objects.requireNonNull(proof);
        if (!role.worker().equals(owner.workerExecutionIdentity())
                || !NativeCapabilityLoader.loadInventory().inventory().equals(registered)
                || !role.inventoryMatches(registered)) {
            throw new IllegalArgumentException("External Lance read differs from the registered original Worker");
        }
    }

    /** Projects a single local binding after Meta rechecks the dispatch and current registration. */
    public TaskRequest prepare(ValidatedTaskSubmission admitted, WorkerCatalogRuntime catalogs) {
        var original = admitted.submission().taskRequest();
        requireCurrent(original);
        var source = role.requireTask(original, owner.workerExecutionIdentity());
        var approval = admitted.submission().taskApproval();
        var seal = ExternalLanceReadQualification.requireApproval(original, approval);
        java.util.function.Supplier<Runnable> select = () -> {
            var current = proof.verifyExternalLance(seal, approval);
            if (current.originalControlEpoch() != original.getAttempt().getControlEpoch()
                    || current.writeHead().isPresent()) {
                throw new IllegalStateException("External read lost its original execution authority");
            }
            requireCurrent(original);
            return current::requireFresh;
        };
        try (var lease = catalogs.leaseExternalOssRead(original, source, () -> requireCurrent(original), select)) {
            var storage = lease.storageBinding();
            var registration = source.getFileDetail().getScanPartition().getExternalLance();
            var local = QualifiedExternalLanceRead.newBuilder()
                    .setTaskSha256(seal.getCanonicalRequestChecksum().getDigest())
                    .setScopeSha256(registration.getExactRevisionScopeSha256())
                    .setRegistrationSha256(registration.getRegistrationSha256())
                    .setEvidenceSha256(registration.getEvidenceSha256())
                    .setClosureSha256(registration.getClosureSha256());
            requireCurrent(original);
            return original.toBuilder().addWorkerLocalStorageBindings(
                    storage.toBuilder().setQualifiedExternalLanceRead(local)).build();
        }
    }

    private void requireCurrent(TaskRequest task) {
        if (task.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("External Lance original read expired");
        }
        owner.verifyCurrentOwner(task.getAttempt());
    }
}
