package org.pangrova.worker.catalog;

import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Plan;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceScalarIndexReadQualification;
import org.pangrova.protocol.catalog.NativeScalarIndexReadCodec;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.QualifiedLanceScalarRead;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

import java.util.Optional;

/** Independent private qualification of one original scalar READ, before the existing Native creation. */
@Internal
public final class NativeScalarReadTaskQualification {
    private final CurrentOwner taskChecks;
    private final NativeScalarIndexReadProfile profile;

    /** The private host uses the actual running Worker and its loaded Native inventory. */
    public NativeScalarReadTaskQualification(CurrentOwner currentOwner, LanceScalarIndexReadQualification release,
            org.pangrova.protocol.v2.CapabilityInventory actual) {
        this.taskChecks = java.util.Objects.requireNonNull(currentOwner);
        java.util.Objects.requireNonNull(release).requireInventory(actual);
        this.profile = release.profile();
    }

    public static boolean containsScalar(TaskRequest request) {
        return request.getSplitsList().stream().anyMatch(split -> split.hasFileDetail()
                && split.getFileDetail().hasLanceScalarIndex());
    }

    /** The signed OSS profile and its live Native inventory are mandatory even after Meta approval. */
    TaskRequest prepareOssBtree(TaskRequest original, WorkerCatalogRuntime catalogs) {
        if (profile != NativeScalarIndexReadProfile.OSS_SINGLE
                || !org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.ossBtree(original)) {
            throw new SecurityException("OSS B-tree read requires the qualified single-segment owner");
        }
        return prepare(original, catalogs);
    }

    /** Binds the already authenticated retained query admission, never a new storage authorization. */
    public TaskRequest prepare(TaskRequest original, WorkerCatalogRuntime catalogs) {
        requireTask(original, catalogs);
        requireCurrent(original);
        var split = original.getSplits(0);
        var scalar = split.getFileDetail().getLanceScalarIndex();
        var accepted = scalar.getAcceptedSnapshot();
        var selected = NativeScalarIndexReadCodec.requireSelection(scalar, split.getCatalog(), profile);
        requirePredicate(original, split, scalar);
        long bytes = selected.manifest().revision().sizeBytes();
        for (var object : selected.objects()) bytes = Math.addExact(bytes, object.revision().sizeBytes());
        if (bytes > original.getResourceGrant().getObjectStoreReadBytes()) {
            throw new IllegalArgumentException(
                    "Original scalar receipt cohort exceeds its already admitted I/O budget");

        }
        boolean oss = profile == NativeScalarIndexReadProfile.OSS_SINGLE;
        var marker = QualifiedLanceScalarRead.newBuilder()
                .setTaskSha256(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(original)))
                .setSelectionSha256(ProtocolChecksums.sha256(scalar.toByteArray()).getDigest())
                .setExactContributors(profile.contributors())
                .setExactResidual(profile == NativeScalarIndexReadProfile.EXACT_TWO_RESIDUAL).build();
        try (var lease = oss ? catalogs.leaseQualifiedOssScalar(accepted, original.getSecurity(), marker)
                : catalogs.leaseControl(split.getCatalog(), original.getSecurity(), Optional.empty())) {
            if (lease.storageBinding().hasS3() == oss || lease.storageBinding().hasOss() != oss) {
                throw new IllegalArgumentException("Scalar read requires its original retained provider deployment");
            }
            lease.requireDatasetLocation(accepted.getDatasetUri());
            if (!oss) WorkerStorageRevisionScope.requireSourceSnapshot(accepted, lease.storageBinding());
            lease.requireDatasetLocation(selected.manifest().uri());
            selected.objects().forEach(object -> lease.requireDatasetLocation(object.uri()));
            requireCurrent(original);
            var storage = oss ? lease.storageBinding()
                    : lease.storageBinding().toBuilder().setQualifiedLanceScalarRead(marker).build();
            return original.toBuilder().addWorkerLocalStorageBindings(storage).build();
        }
    }

    private void requireTask(TaskRequest original, WorkerCatalogRuntime catalogs) {
        CanonicalTaskRequests.validateForAdmission(original);
        if (catalogs == null || original.getTaskKind() != TaskKind.TASK_KIND_READ
                || original.getSplitsCount() != 1 || original.getOperatorBindingsCount() != 0
                || original.getExchangeInputsCount() != 0 || original.hasWorkerLocalCopyInput()
                || original.getExecutionOptions().hasWrite()
                || original.getDeadlineEpochMs() <= System.currentTimeMillis()
                || original.getResourceGrant().getNativeMemoryBytes() <= 0
                || original.getResourceGrant().getObjectStoreReadBytes() <= 0
                || !taskChecks.workerExecutionIdentity().toProto()
                        .equals(original.getAttempt().getWorkerExecutionIdentity())
                || !containsScalar(original)) {
            throw new IllegalArgumentException("Scalar read requires one original qualified ordinary READ task");
        }
    }

    private void requirePredicate(TaskRequest original, org.pangrova.protocol.v2.DataSplit split,
            org.pangrova.protocol.v2.LanceScalarIndexReadSelection scalar) {
        var accepted = scalar.getAcceptedSnapshot();
        try {
            var query = Plan.parseFrom(original.getSubstraitPlan());
            var expected = NativeScalarIndexReadCodec.split(split.getSourceId(), scalar, query, profile);
            if (!expected.equals(split) || !accepted.getTenantId().equals(original.getSecurity().getTenantId())) {
                throw new IllegalArgumentException("Scalar lookup differs from the original admitted query split");
            }
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Invalid original scalar query plan", malformed);
        }
    }

    private void requireCurrent(TaskRequest request) {
        var attempt = request.getAttempt();
        taskChecks.verifyCurrentOwner(attempt);
        if (request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Original scalar query deadline expired");
        }
    }
}
