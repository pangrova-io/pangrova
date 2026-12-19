package org.pangrova.worker.catalog;

import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Plan;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceOfficialIndexQualification;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.catalog.NativeOfficialIndexReadCodec;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.QualifiedLanceOfficialIndexRead;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;
import org.pangrova.protocol.v2.LanceOfficialIndexSpec;

/** Independent private qualification of one original official ranked READ, before the existing Native creation. */
@Internal
public final class NativeOfficialReadTaskQualification {
    private final CurrentOwner taskChecks;
    private final Predicate<LanceOfficialIndexSpec> profile;

    /** Installs the original independent selected-read release role of this registered Worker. */
    public NativeOfficialReadTaskQualification(CurrentOwner currentOwner, LanceOfficialIndexQualification qualification,
            CapabilityInventory actualRegisteredInventory) {
        this(currentOwner, qualifiedProfile(qualification, actualRegisteredInventory));
    }

    /** The private host uses the actual running Worker and its loaded Native inventory. */
    public NativeOfficialReadTaskQualification(CurrentOwner currentOwner, Predicate<LanceOfficialIndexSpec> profile) {
        this.taskChecks = java.util.Objects.requireNonNull(currentOwner);
        this.profile = Objects.requireNonNull(profile);
        var actual = NativeCapabilityLoader.loadInventory().inventory();
        if (!CanonicalProtocolIdentity.current().equals(actual.getProtocol())) {
            throw new IllegalStateException("Official ranked read requires the actual matching Native inventory");
        }
    }

    private static Predicate<LanceOfficialIndexSpec> qualifiedProfile(LanceOfficialIndexQualification qualification,
            CapabilityInventory actualRegisteredInventory) {
        var actual = NativeCapabilityLoader.loadInventory().inventory();
        if (!actual.equals(actualRegisteredInventory)) {
            throw new IllegalStateException("Official ranked read requires its actual registered Native inventory");
        }
        qualification.requireRole(LanceIndexQualificationRole.SELECTED_READ);
        qualification.requireInventory(actual);
        return qualification::supports;
    }

    public static boolean containsOfficial(TaskRequest request) {
        return request.getSplitsList().stream().anyMatch(split -> split.hasFileDetail()
                && split.getFileDetail().hasLanceOfficialIndex());
    }

    /** Binds the already authenticated retained query admission, never a new storage authorization. */
    public TaskRequest prepare(TaskRequest original, WorkerCatalogRuntime catalogs) {
        requireTask(original, catalogs);
        requireCurrent(original);
        var split = original.getSplits(0);
        var selectedQuery = split.getFileDetail().getLanceOfficialIndex();
        if (!profile.test(selectedQuery.getSpec())) {
            throw new IllegalStateException("Official ranked profile is unqualified");
        }
        var accepted = selectedQuery.getAcceptedSnapshot();
        var selected = NativeOfficialIndexReadCodec.requireSelection(selectedQuery, split.getCatalog());
        requireSemanticPlan(original, split, selectedQuery);
        long bytes = selected.manifest().revision().sizeBytes();
        for (var object : selected.objects()) bytes = Math.addExact(bytes, object.revision().sizeBytes());
        if (bytes > original.getResourceGrant().getObjectStoreReadBytes()) {
            throw new IllegalArgumentException(
                    "Original official ranked receipt cohort exceeds its already admitted I/O budget");

        }
        try (var lease = catalogs.leaseControl(split.getCatalog(), original.getSecurity(), Optional.empty())) {
            if (!lease.storageBinding().hasS3() || lease.storageBinding().hasOss()) {
                throw new IllegalArgumentException("Official ranked read requires its original retained S3 deployment");
            }
            lease.requireDatasetLocation(accepted.getDatasetUri());
            WorkerStorageRevisionScope.requireSourceSnapshot(accepted, lease.storageBinding());
            lease.requireDatasetLocation(selected.manifest().uri());
            selected.objects().forEach(object -> lease.requireDatasetLocation(object.uri()));
            requireCurrent(original);
            var marker = QualifiedLanceOfficialIndexRead.newBuilder()
                    .setTaskSha256(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(original)))
                    .setSelectionSha256(ProtocolChecksums.sha256(selectedQuery.toByteArray()).getDigest()).build();
            return original.toBuilder().addWorkerLocalStorageBindings(
                    lease.storageBinding().toBuilder().setQualifiedLanceOfficialIndexRead(marker)).build();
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
                || !containsOfficial(original)) {
            throw new IllegalArgumentException(
                    "Official ranked read requires one original qualified ordinary READ task");
        }
    }

    private static void requireSemanticPlan(TaskRequest original, org.pangrova.protocol.v2.DataSplit split,
            org.pangrova.protocol.v2.LanceOfficialIndexReadSelection selectedQuery) {
        var accepted = selectedQuery.getAcceptedSnapshot();
        try {
            var query = Plan.parseFrom(original.getSubstraitPlan());
            var expected = NativeOfficialIndexReadCodec.split(split.getSourceId(), selectedQuery, query);
            var columns = NativeOfficialIndexReadCodec.resultColumnTypes(query, original.getResultColumnTypesList());
            if (!columns.equals(original.getResultColumnTypesList())
                    || (!columns.isEmpty() && !original.getExecutionOptions().getDirectResultOutput())
                    || !expected.equals(split)
                    || !accepted.getTenantId().equals(original.getSecurity().getTenantId())) {
                throw new IllegalArgumentException(
                        "Official ranked selection differs from the original admitted query split");
            }
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Invalid original official ranked query plan", malformed);
        }
    }

    private void requireCurrent(TaskRequest request) {
        var attempt = request.getAttempt();
        taskChecks.verifyCurrentOwner(attempt);
        if (request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Original official ranked query deadline expired");
        }
    }
}
