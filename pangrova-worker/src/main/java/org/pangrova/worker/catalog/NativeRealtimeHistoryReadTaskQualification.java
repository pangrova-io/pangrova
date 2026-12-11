package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Plan;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.task.CanonicalTaskRequests;
import org.pangrova.protocol.v2.LanceRealtimeHistoryReadSelection;
import org.pangrova.protocol.v2.QualifiedLanceRealtimeHistoryRead;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.task.TaskManager;

import java.util.Objects;
import java.util.Optional;

/** Exactly one original immutable Dataset event-stage READ, never a live table or writer. */
@Internal
public final class NativeRealtimeHistoryReadTaskQualification {
    /** Trusted existing Dataset source/lease owner, not a default proof provider. */
    public interface OriginalReadOwner {
        /**
         * Independently checks the original task, held DatasetVersion/source manifest,
         * exact stage/member receipt and read lease against the same authorized invocation.
         * Returns the original immutable source-manifest digest, never an echoed task field.
         */
        ByteString requireOriginalRead(TaskRequest task, LanceRealtimeHistoryReadSelection selection);
    }

    private final TaskManager tasks;
    private final OriginalReadOwner owner;

    /** Installs the actual existing read owner for the independently qualified release. */
    public NativeRealtimeHistoryReadTaskQualification(TaskManager tasks, OriginalReadOwner owner) {
        this.tasks = Objects.requireNonNull(tasks);
        this.owner = Objects.requireNonNull(owner);
        if (!CanonicalProtocolIdentity.current().equals(NativeCapabilityLoader.loadInventory().inventory()
                .getProtocol())) {
            throw new IllegalStateException("Retained event READ requires the actual matching Native inventory");
        }
    }

    public static boolean containsHistory(TaskRequest request) {
        return request.getSplitsList().stream().anyMatch(split -> split.hasFileDetail()
                && split.getFileDetail().hasLanceRealtimeHistory());
    }

    /** Lends the original read task's local storage only after independent manifest/lease verification. */
    public TaskRequest prepare(TaskRequest original, WorkerCatalogRuntime catalogs) {
        requireTask(original, catalogs);
        requireCurrent(original);
        var split = original.getSplits(0);
        var history = split.getFileDetail().getLanceRealtimeHistory();
        var selected = NativeRealtimeHistoryReadCodec.requireSelection(history, split.getCatalog());
        NativeRealtimeHistoryReadCodec.requireImmutableRetention(history, original.getDeadlineEpochMs());
        var accepted = history.getStage().getAcceptedBase();
        requireOriginalPlan(original, split, history);
        requireGrant(original, selected);
        var sourceManifest = owner.requireOriginalRead(original, history);
        if (sourceManifest == null || sourceManifest.size() != 32
                || !sourceManifest.equals(original.getSourceManifestSha256())) {
            throw new IllegalStateException("No independently held original Dataset source manifest");
        }
        try (var lease = catalogs.leaseControl(split.getCatalog(), original.getSecurity(), Optional.empty())) {
            var storage = lease.storageBinding();
            if (!storage.hasS3() || storage.hasOss() || storage.hasOrdinaryOssWritePolicy()
                    || storage.hasQualifiedLanceOssBlobWrite()) {
                throw new IllegalArgumentException("Retained event history differs from its original read-only scope");
            }
            lease.requireDatasetLocation(accepted.getDatasetUri());
            WorkerStorageRevisionScope.requireSourceSnapshot(accepted, storage);
            lease.requireDatasetLocation(selected.manifest().uri());
            lease.requireDatasetLocation(selected.originalStage().uri());
            selected.members().forEach(member -> lease.requireDatasetLocation(member.uri()));
            requireCurrent(original);
            if (!sourceManifest.equals(owner.requireOriginalRead(original, history))) {
                throw new IllegalStateException("Original Dataset source manifest changed during read admission");
            }
            var marker = QualifiedLanceRealtimeHistoryRead.newBuilder()
                    .setTaskSha256(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(original)))
                    .setSelectionSha256(ProtocolChecksums.sha256(history.toByteArray()).getDigest())
                    .setSourceManifestSha256(sourceManifest).build();
            return original.toBuilder().addWorkerLocalStorageBindings(
                    storage.toBuilder().setQualifiedLanceRealtimeHistoryRead(marker)).build();
        }
    }

    private void requireTask(TaskRequest original, WorkerCatalogRuntime catalogs) {
        CanonicalTaskRequests.validateForAdmission(original);
        if (catalogs == null || original.getTaskKind() != TaskKind.TASK_KIND_READ
                || original.getSplitsCount() != 1 || original.getOperatorBindingsCount() != 0
                || original.getExchangeInputsCount() != 0 || original.hasWorkerLocalCopyInput()
                || original.getExecutionOptions().hasWrite()
                || original.getResourceGrant().getNativeMemoryBytes() <= 0
                || original.getResourceGrant().getObjectStoreReadBytes() <= 0
                || !tasks.workerExecutionIdentity().toProto().equals(original.getAttempt()
                        .getWorkerExecutionIdentity()) || !containsHistory(original)) {
            throw new IllegalArgumentException("Retained event history requires its one original admitted READ task");
        }
    }

    private static void requireOriginalPlan(TaskRequest original, org.pangrova.protocol.v2.DataSplit split,
            LanceRealtimeHistoryReadSelection history) {
        try {
            var plan = Plan.parseFrom(original.getSubstraitPlan());
            var projection = NativeDatasetReadPlanCodec.physicalProjection(plan).requireHistorySplit(split);
            if (!projection.equals(history.getPhysicalProjectionList())
                    || !NativeRealtimeHistoryReadCodec.split(split.getSourceId(), history, split.getCatalog())
                            .equals(split)
                    || !history.getStage().getAcceptedBase().getTenantId().equals(original.getSecurity()
                            .getTenantId())) {
                throw new IllegalArgumentException("Retained event selection differs from its original physical plan");
            }
        } catch (InvalidProtocolBufferException error) {
            throw new IllegalArgumentException("Invalid original retained event query plan", error);
        }
    }

    private static void requireGrant(TaskRequest original, NativeRealtimeHistoryReadCodec.ReadSelection selection) {
        long bytes = Math.addExact(selection.manifest().revision().sizeBytes(),
                selection.originalStage().revision().sizeBytes());
        for (var member : selection.members()) bytes = Math.addExact(bytes, member.revision().sizeBytes());
        if (bytes > original.getResourceGrant().getObjectStoreReadBytes()) {
            throw new IllegalArgumentException("Retained event cohort exceeds its original admitted read grant");
        }
    }

    private void requireCurrent(TaskRequest request) {
        var attempt = request.getAttempt();
        tasks.verifyControlEpochForAdmission(attempt.getControlEpoch());
        tasks.verifyExecutionOwnerForControl(attempt.getQueryOrJobId(), attempt.getExecutionOwner());
        if (request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Original retained event READ deadline expired");
        }
    }
}
