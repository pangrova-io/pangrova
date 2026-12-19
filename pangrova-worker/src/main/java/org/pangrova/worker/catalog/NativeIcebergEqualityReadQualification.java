package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.IcebergEqualityReadQualification;
import org.pangrova.protocol.catalog.IcebergMixedReadQualification;
import org.pangrova.protocol.source.IcebergEqualityReadContract;
import org.pangrova.protocol.source.IcebergMixedReadContract;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import java.util.function.Consumer;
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
    private final Optional<Consumer<TaskAdmissionSealRequest>> externalProof;
    private final Optional<IcebergEqualityReadQualification> qualification;
    private final Optional<IcebergMixedReadQualification> mixedQualification;

    /** Binds the verified release to the Native inventory registered by the same process. */
    public NativeIcebergEqualityReadQualification(CurrentOwner owner,
            IcebergEqualityReadQualification qualification, CapabilityInventory registered) {
        this(owner, Optional.of(qualification), Optional.empty(), registered, Optional.empty());
    }

    /** Installs a separate signed mixed cohort; an equality-only proof is not accepted here. */
    public NativeIcebergEqualityReadQualification(CurrentOwner owner,
            IcebergMixedReadQualification qualification, CapabilityInventory registered,
            Consumer<TaskAdmissionSealRequest> externalProof) {
        this(owner, Optional.empty(), Optional.of(qualification), registered, Optional.of(externalProof));
    }

    private NativeIcebergEqualityReadQualification(CurrentOwner owner,
            Optional<IcebergEqualityReadQualification> qualification,
            Optional<IcebergMixedReadQualification> mixedQualification, CapabilityInventory registered,
            Optional<Consumer<TaskAdmissionSealRequest>> externalProof) {
        this.externalProof = externalProof;
        this.owner = Objects.requireNonNull(owner);
        this.qualification = qualification;
        this.mixedQualification = mixedQualification;
        var installed = NativeCapabilityLoader.loadInventory().inventory();
        if (!installed.equals(registered)) {
            throw new IllegalStateException("Iceberg equality read requires its registered Native inventory");
        }
        qualification.ifPresent(role -> role.requireInventory(installed));
        mixedQualification.ifPresent(role -> role.requireInventory(installed));
    }

    /** Adds only original task-local readonly evidence to the authenticated envelope. */
    public TaskRequest prepare(TaskRequest original, WorkerCatalogRuntime catalogs) {
        CanonicalTaskRequests.validateForAdmission(original);
        requireCurrent(original);
        boolean mixed = original.getSplitsList().stream().anyMatch(IcebergMixedReadContract::hasPositions);
        var source = mixed ? mixedQualification.orElseThrow(
                () -> new IllegalStateException("No independently qualified original Iceberg mixed READ owner"))
                        .requireOriginalTask(original, owner.workerExecutionIdentity())
                : IcebergEqualityReadContract.requireTask(original);
        var equalityRole = mixed ? null : qualification.orElseThrow(
                () -> new IllegalStateException("No independently qualified original Iceberg equality READ owner"));
        long maximumKeys = mixed ? IcebergMixedReadQualification.MAXIMUM_EQUALITY_KEYS
                : equalityRole.maximumDecodedKeys();
        long maximumKeyBytes = mixed ? IcebergMixedReadQualification.MAXIMUM_EQUALITY_KEY_BYTES
                : equalityRole.maximumEncodedKeyBytes();
        long memory = original.getResourceGrant().getNativeMemoryBytes();
        long dependentSplits = original.getSplitsList().stream()
                .filter(IcebergEqualityReadContract::isCandidate).count();
        if (catalogs == null || (!mixed && !equalityRole.supports(source, original.getSecurity().getTenantId(),
                owner.workerExecutionIdentity())) || maximumKeyBytes >= memory || maximumKeys < dependentSplits
                || maximumKeyBytes < dependentSplits
                || maximumKeys > (memory - maximumKeyBytes) / KEY_ACCOUNTING_OVERHEAD_BYTES) {
            throw new IllegalStateException("Iceberg equality READ lacks its qualified original Worker budgets");
        }
        try (var lease = catalogs.leaseControl(source.getCatalog(), original.getSecurity(), Optional.empty())) {
            var storage = lease.storageBinding();
            requireReadOnly(storage);
            lease.requireDatasetLocation(source.getIcebergExactTableRoot());
            for (var split : original.getSplitsList()) {
                lease.requireDatasetLocation(split.getOpaqueLocation());
                var route = IcebergMixedReadContract.hasPositions(split)
                        ? WorkerStorageRevisionScope.icebergMixedFileLocation(split, storage)
                        : IcebergEqualityReadContract.isCandidate(split)
                                ? WorkerStorageRevisionScope.icebergEqualityFileLocation(split, storage)
                                : WorkerStorageRevisionScope.sourceFileLocation(split, storage);
                for (var file : split.getFileDetail().getIceberg().getDeleteFilesList()) {
                    lease.requireDatasetLocation(file.getOpaqueLocation());
                    var revision = ObjectRevisionCodec.decode(file.hasPositionDependency()
                            ? file.getPositionDependency().getOriginalRevision()
                            : file.getEqualityDependency().getOriginalRevision());
                    route.requireRevisionPath(revision.provider(), revision);
                }
            }
            requireCurrent(original);
            var role = QualifiedIcebergEqualityRead.newBuilder()
                    .setTaskSha256(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(original)))
                    .setScopeSha256(source.getExactSourceRevision().getScopeSha256())
                    .setMaximumDecodedKeys(maximumKeys).setMaximumEncodedKeyBytes(maximumKeyBytes);
            if (mixed) role.setMaximumDecodedPositionRows(IcebergMixedReadQualification.MAXIMUM_POSITION_ROWS);
            return original.toBuilder().addWorkerLocalStorageBindings(
                    storage.toBuilder().setQualifiedIcebergEqualityRead(role)).build();
        }
    }

    /** Require both the registered Worker cohort and current durable SELECT before resolving any secret. */
    public TaskRequest prepareOriginallyAdmittedExternal(
            org.pangrova.protocol.rest.task.ValidatedTaskSubmission admitted, WorkerCatalogRuntime catalogs) {
        var original = admitted.submission().taskRequest();
        requireCurrent(original);
        var role = mixedQualification.orElseThrow(
                () -> new IllegalStateException("No independently qualified external Iceberg mixed READ owner"));
        var source = role.requireOriginalExternalTask(original, owner.workerExecutionIdentity());
        var seal = CanonicalTaskAdmissionSeals.create(original);
        externalProof.orElseThrow().accept(seal);
        requireCurrent(original);
        try (var lease = catalogs.leaseExternalIcebergOssRead(original, source, () -> requireCurrent(original))) {
            var storage = lease.storageBinding();
            requireReadOnly(storage);
            requireCurrent(original);
            var local = QualifiedIcebergEqualityRead.newBuilder()
                    .setTaskSha256(seal.getCanonicalRequestChecksum().getDigest())
                    .setScopeSha256(source.getExactSourceRevision().getScopeSha256())
                    .setMaximumDecodedKeys(IcebergMixedReadQualification.MAXIMUM_EQUALITY_KEYS)
                    .setMaximumEncodedKeyBytes(IcebergMixedReadQualification.MAXIMUM_EQUALITY_KEY_BYTES)
                    .setMaximumDecodedPositionRows(IcebergMixedReadQualification.MAXIMUM_POSITION_ROWS)
                    .setExternalRegistrationSha256(source.getExternalIcebergRead().getRegistrationSha256());
            return original.toBuilder().addWorkerLocalStorageBindings(
                    storage.toBuilder().setQualifiedIcebergEqualityRead(local)).build();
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
