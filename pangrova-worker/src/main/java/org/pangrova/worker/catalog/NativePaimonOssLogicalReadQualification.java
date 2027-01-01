package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.catalog.PaimonOssLogicalReadContract;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.QualifiedPaimonOssLogicalRead;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;

/** Enriches an original registered Paimon READ only after its independent same-version role checks. */
@Internal
public final class NativePaimonOssLogicalReadQualification {
    private final CurrentOwner taskChecks;
    private final PaimonOssLogicalReadQualification qualification;

    /** Installs only the exact signed release matching the registered Native process. */
    public NativePaimonOssLogicalReadQualification(CurrentOwner currentOwner,
            PaimonOssLogicalReadQualification qualification, CapabilityInventory registered) {
        this.taskChecks = java.util.Objects.requireNonNull(currentOwner);
        this.qualification = Objects.requireNonNull(qualification);
        var installed = NativeCapabilityLoader.loadInventory().inventory();
        if (!installed.equals(registered)) {
            throw new IllegalStateException("Paimon OSS logical role requires its actual registered Native inventory");
        }
        qualification.requireInventory(installed);
    }

    /** Lends the existing local read route to the same admitted and still active original task. */
    public TaskRequest prepare(TaskRequest original, WorkerCatalogRuntime catalogs) {
        return prepare(original,catalogs,null);
    }

    public TaskRequest prepareFixedMutation(org.pangrova.protocol.rest.task.SubmitTaskRequest submitted,WorkerCatalogRuntime catalogs) {
        var task=submitted.taskRequest();
        if(!org.pangrova.protocol.catalog.PaimonMutationTaskContract.signedOss(submitted.taskApproval())) throw new SecurityException("Missing original OSS fixed writer");
        org.pangrova.protocol.catalog.PaimonWriteTaskContract.require(task,submitted.taskApproval());
        catalogs.requireOriginalFixedOssWriter(task);
        return prepare(task,catalogs,org.pangrova.protocol.checksum.ProtocolChecksums.sha256(submitted.taskApproval()).getDigest());
    }

    private TaskRequest prepare(TaskRequest original,WorkerCatalogRuntime catalogs,ByteString approvedWriter) {
        CanonicalTaskRequests.validateForAdmission(original);
        var source=approvedWriter==null ? PaimonOssLogicalReadContract.requireTask(original)
                : PaimonOssLogicalReadContract.fixedMutationInputs(original);
        requireCurrent(original);
        if (catalogs == null || !qualification.supports(source, taskChecks.workerExecutionIdentity())) {
            throw new IllegalStateException("The Worker is not independently qualified for this Paimon OSS root");
        }
        try (var lease = catalogs.leaseControl(source.catalog(), original.getSecurity(), Optional.empty())) {
            var storage = lease.storageBinding();
            requireReadOnly(storage);
            lease.requireDatasetLocation(source.tableRoot());
            for (var split : original.getSplitsList()) {
                var route = WorkerStorageRevisionScope.sourceFileLocation(split, storage);
                var locations = ExactSourceReadContract.memberLocations(split);
                var members = ExactSourceReadContract.memberRevisions(split);
                for (int index = 0; index < members.size(); index++) {
                    lease.requireDatasetLocation(locations.get(index));
                    route.requireRevisionPath(StorageType.OSS, members.get(index));
                }
            }
            requireCurrent(original);
            var role = QualifiedPaimonOssLogicalRead.newBuilder()
                    .setTaskSha256(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(original)))
                    .setScopeSha256(ByteString.copyFrom(HexFormat.of().parseHex(source.scopeSha256())));
            if (approvedWriter!=null) {
                catalogs.requireOriginalFixedOssWriter(original);
                role.setOriginalFixedMutationApprovalSha256(approvedWriter);
            }
            return original.toBuilder().addWorkerLocalStorageBindings(
                    storage.toBuilder().setQualifiedPaimonOssLogicalRead(role)).build();
        }
    }

    private static void requireReadOnly(ObjectStoreExecutionBinding storage) {
        if (!storage.hasOss() || !NativeStorageScopeResolver.isUnqualifiedRoute(storage)) {
            throw new IllegalArgumentException("Original Paimon OSS logical read requires its own readonly scope");
        }
    }

    private void requireCurrent(TaskRequest original) {
        var attempt = original.getAttempt();
        if (!taskChecks.workerExecutionIdentity().toProto().equals(attempt.getWorkerExecutionIdentity())
                || original.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Original Paimon OSS logical read no longer belongs to this Worker");
        }
        taskChecks.verifyCurrentOwner(attempt);
    }
}
