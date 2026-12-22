package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.ExternalPaimonReadQualification;
import org.pangrova.protocol.rest.task.ValidatedTaskSubmission;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.QualifiedExternalPaimonRead;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

import java.util.Objects;
import java.util.function.Consumer;

/** Rechecks original issuance and V161 membership before lending the exact OSS reader its credentials. */
@Internal
public final class NativeExternalPaimonRead {
    private final CurrentOwner owner;
    private final ExternalPaimonReadQualification role;
    private final Consumer<TaskAdmissionSealRequest> proof;

    /** Only the original qualified registered process can install this reader. */
    public NativeExternalPaimonRead(CurrentOwner owner, ExternalPaimonReadQualification role,
            CapabilityInventory registered, Consumer<TaskAdmissionSealRequest> proof) {
        this.owner = Objects.requireNonNull(owner);
        this.role = Objects.requireNonNull(role);
        this.proof = Objects.requireNonNull(proof);
        if (!role.worker().equals(owner.workerExecutionIdentity())
                || !NativeCapabilityLoader.loadInventory().inventory().equals(registered)
                || !role.inventoryMatches(registered)) {
            throw new IllegalArgumentException("External Paimon read differs from the registered original Worker");
        }
    }

    /** Projects a single local binding after the Coordinator rechecks the journal and current registration. */
    public TaskRequest prepare(ValidatedTaskSubmission admitted, WorkerCatalogRuntime catalogs) {
        var original = admitted.submission().taskRequest();
        requireCurrent(original);
        var source = role.requireTask(original, owner.workerExecutionIdentity());
        var seal = CanonicalTaskAdmissionSeals.create(original);
        proof.accept(seal);
        requireCurrent(original);
        try (var lease = catalogs.leaseExternalOssRead(original, source, () -> requireCurrent(original))) {
            var storage = lease.storageBinding();
            var registration = source.getExternalPaimonRead();
            var local = QualifiedExternalPaimonRead.newBuilder()
                    .setTaskSha256(seal.getCanonicalRequestChecksum().getDigest())
                    .setScopeSha256(source.getExactSourceRevision().getScopeSha256())
                    .setRegistrationSha256(registration.getRegistrationSha256())
                    .setClosureSha256(registration.getClosureSha256());
            requireCurrent(original);
            return original.toBuilder().addWorkerLocalStorageBindings(
                    storage.toBuilder().setQualifiedExternalPaimonRead(local)).build();
        }
    }

    private void requireCurrent(TaskRequest task) {
        if (task.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("External Paimon original read expired");
        }
        owner.verifyCurrentOwner(task.getAttempt());
    }
}
