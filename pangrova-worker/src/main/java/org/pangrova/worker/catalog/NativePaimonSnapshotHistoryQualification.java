package org.pangrova.worker.catalog;

import java.util.Objects;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification;
import org.pangrova.protocol.catalog.PaimonAcceptedSnapshotReadContract;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

/** Enforces independently signed history and LOOKUP READ cohorts on the original Native Worker. */
@Internal
public final class NativePaimonSnapshotHistoryQualification {
    private final String workerId;
    private final CurrentOwner owner;
    private final PaimonSnapshotHistoryQualification qualification;
    private final CapabilityInventory inventory;

    /** The real installed process must match both the registered inventory and the signed inventory. */
    public NativePaimonSnapshotHistoryQualification(String workerId, CurrentOwner owner,
            PaimonSnapshotHistoryQualification qualification, CapabilityInventory registered) {
        if (Objects.requireNonNull(workerId).isBlank()) throw new IllegalArgumentException("Missing registered Worker");
        this.workerId = workerId;
        this.owner = Objects.requireNonNull(owner);
        this.qualification = Objects.requireNonNull(qualification);
        inventory = NativeCapabilityLoader.loadInventory().inventory();
        if (!inventory.equals(registered)) {
            throw new IllegalStateException("Paimon snapshot history requires the actual registered Native inventory");
        }
        qualification.requireInventory(inventory);
    }

    /** Reuses the ordinary catalog lease, including its original table, tenant and S3 boundary. */
    public TaskRequest prepare(TaskRequest request, WorkerCatalogRuntime runtime) {
        CanonicalTaskRequests.validateForAdmission(request);
        requireAdmitted(request, workerId, owner, qualification, inventory);
        var prepared = WorkerNativeStorageTasks.prepare(request, runtime);
        requireCurrent(request, owner);
        return prepared;
    }

    static void requireAdmitted(TaskRequest request, String workerId, CurrentOwner owner,
            PaimonSnapshotHistoryQualification role,
            CapabilityInventory inventory) {
        PaimonAcceptedSnapshotReadContract.requireTask(request);
        requireCurrent(request, owner);
        String tenant = request.getSecurity().getTenantId();
        var identity = owner.workerExecutionIdentity();
        if (request.getExecutionOptions().hasWrite() || request.getOperatorBindingsCount() != 0
                || request.hasWorkerLocalCopyInput() || request.hasCdcIngest() || request.hasCompactionStage()
                || request.getSplitsCount() == 0 || request.getSplitsList().stream()
                        .anyMatch(split -> !PaimonAcceptedSnapshotReadContract.needsSignedWorker(split))) {
            throw new IllegalStateException("Expected one original Paimon snapshot history READ scope");
        }
        var scopes = request.getSplitsList().stream()
                .map(split -> PaimonAcceptedSnapshotReadContract.placementSource(split, tenant)).distinct().toList();
        if (scopes.size() != 1 || !role.supports(scopes.get(0), workerId, identity, inventory)) {
            throw new IllegalStateException("Paimon snapshot history is not qualified for the original Worker scope");
        }
    }

    private static void requireCurrent(TaskRequest request, CurrentOwner owner) {
        var attempt = request.getAttempt();
        if (!owner.workerExecutionIdentity().toProto().equals(attempt.getWorkerExecutionIdentity())
                || request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Paimon snapshot history no longer belongs to its original Worker");
        }
        owner.verifyCurrentOwner(attempt);
    }
}
