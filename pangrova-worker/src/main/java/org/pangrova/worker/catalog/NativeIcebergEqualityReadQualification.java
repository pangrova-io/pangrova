package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.IcebergEqualityReadQualification;
import org.pangrova.protocol.source.IcebergEqualityReadContract;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.QualifiedIcebergEqualityRead;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

import java.util.Objects;
import java.util.Optional;

/** Projects readonly storage for the current admitted original task after release qualification. */
@Internal
public final class NativeIcebergEqualityReadQualification {
    private static final int KEY_ACCOUNTING_OVERHEAD_BYTES = 64;

    private final CurrentOwner owner;
    private final IcebergEqualityReadQualification qualification;

    /** Binds the verified release to the Native inventory registered by the same process. */
    public NativeIcebergEqualityReadQualification(CurrentOwner owner,
            IcebergEqualityReadQualification qualification, CapabilityInventory registered) {
        this.owner = Objects.requireNonNull(owner);
        this.qualification = Objects.requireNonNull(qualification);
        var installed = NativeCapabilityLoader.loadInventory().inventory();
        if (!installed.equals(registered)) {
            throw new IllegalStateException("Iceberg equality read requires its registered Native inventory");
        }
        qualification.requireInventory(installed);
    }

    /** Adds only original task-local readonly evidence to the authenticated envelope. */
    public TaskRequest prepare(TaskRequest original, WorkerCatalogRuntime catalogs) {
        CanonicalTaskRequests.validateForAdmission(original);
        var source = IcebergEqualityReadContract.requireTask(original);
        requireCurrent(original);
        long memory = original.getResourceGrant().getNativeMemoryBytes();
        long dependentSplits = original.getSplitsList().stream()
                .filter(IcebergEqualityReadContract::isCandidate).count();
        if (catalogs == null || !qualification.supports(source, original.getSecurity().getTenantId(),
                owner.workerExecutionIdentity()) || qualification.maximumEncodedKeyBytes() >= memory
                || qualification.maximumDecodedKeys() < dependentSplits
                || qualification.maximumEncodedKeyBytes() < dependentSplits
                || qualification.maximumDecodedKeys()
                        > (memory - qualification.maximumEncodedKeyBytes()) / KEY_ACCOUNTING_OVERHEAD_BYTES) {
            throw new IllegalStateException("Iceberg equality READ lacks its qualified original Worker budgets");
        }
        try (var lease = catalogs.leaseControl(source.getCatalog(), original.getSecurity(), Optional.empty())) {
            var storage = lease.storageBinding();
            requireReadOnly(storage);
            lease.requireDatasetLocation(source.getIcebergExactTableRoot());
            for (var split : original.getSplitsList()) {
                lease.requireDatasetLocation(split.getOpaqueLocation());
                var route = IcebergEqualityReadContract.isCandidate(split)
                        ? WorkerStorageRevisionScope.icebergEqualityFileLocation(split, storage)
                        : WorkerStorageRevisionScope.sourceFileLocation(split, storage);
                for (var file : split.getFileDetail().getIceberg().getDeleteFilesList()) {
                    lease.requireDatasetLocation(file.getOpaqueLocation());
                    var revision = ObjectRevisionCodec.decode(file.getEqualityDependency().getOriginalRevision());
                    route.requireRevisionPath(revision.provider(), revision);
                }
            }
            requireCurrent(original);
            var role = QualifiedIcebergEqualityRead.newBuilder()
                    .setTaskSha256(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(original)))
                    .setScopeSha256(source.getExactSourceRevision().getScopeSha256())
                    .setMaximumDecodedKeys(qualification.maximumDecodedKeys())
                    .setMaximumEncodedKeyBytes(qualification.maximumEncodedKeyBytes());
            return original.toBuilder().addWorkerLocalStorageBindings(
                    storage.toBuilder().setQualifiedIcebergEqualityRead(role)).build();
        }
    }

    private static void requireReadOnly(ObjectStoreExecutionBinding storage) {
        if (storage.hasS3() == storage.hasOss() || storage.hasOrdinaryOssWritePolicy()
                || storage.hasQualifiedPaimonOssLogicalRead() || storage.hasQualifiedIcebergEqualityRead()
                || storage.hasQualifiedLanceScalarRead() || storage.hasQualifiedLanceOfficialIndexRead()
                || storage.hasQualifiedLanceOssBlobRead() || storage.hasQualifiedLanceOssBlobWrite()
                || storage.hasQualifiedLanceOssSelectedRead() || storage.hasQualifiedLanceRealtimeHistoryRead()) {
            throw new IllegalArgumentException("Iceberg equality READ requires its original readonly scope");
        }
    }

    private void requireCurrent(TaskRequest task) {
        var attempt = task.getAttempt();
        if (!owner.workerExecutionIdentity().toProto().equals(attempt.getWorkerExecutionIdentity())
                || task.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Original Iceberg equality READ no longer belongs to this Worker");
        }
        owner.verifyCurrentOwner(attempt);
    }
}
