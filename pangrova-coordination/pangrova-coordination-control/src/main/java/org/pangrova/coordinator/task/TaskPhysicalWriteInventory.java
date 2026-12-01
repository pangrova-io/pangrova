package org.pangrova.coordinator.task;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.OriginalSdkWriteIssuance;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.PhysicalWriteIssuance;

import java.util.HexFormat;
import java.util.Objects;

/** Native and original SDK file allocations projected into the sole V156 physical inventory. */
@Internal
public final class TaskPhysicalWriteInventory {
    private TaskPhysicalWriteInventory() {}

    /** Validate the exact NETWORK request and project its original format-owned, pre-issued allocation. */
    public static PhysicalWriteIssuance projectSdk(TaskRequest request, OriginalSdkWriteIssuance original) {
        return projectSdk(request, CanonicalTaskAdmissionSeals.create(request), original);
    }

    static PhysicalWriteIssuance projectSdk(TaskRequest request, TaskAdmissionSealRequest seal,
            OriginalSdkWriteIssuance original) {
        Objects.requireNonNull(original, "original SDK allocation");
        requireOriginalAttempt(request, seal, original);
        requireOriginalOutput(request, seal, original);
        var deployment = original.deployment();
        return new PhysicalWriteIssuance(original.tenant(), original.format(), deployment.catalog(),
                deployment.incarnation(), deployment.revision(), original.qualifiedTable(),
                original.outputHandleSha256(), original.baseSnapshot(), original.executionId(), original.generation(),
                original.uri(), original.allocationSha256());
    }

    private static void requireOriginalAttempt(TaskRequest request, TaskAdmissionSealRequest seal,
            OriginalSdkWriteIssuance original) {
        var output = request.getExecutionOptions().getWrite().getOutputBinding();
        var attempt = seal.getAttempt();
        var owner = attempt.getExecutionOwner();
        if (request.getTaskKind() != TaskKind.TASK_KIND_WRITE || !output.hasConnector()
                || !attempt.hasWorkerExecutionIdentity() || !original.matchesCanonicalSeal(seal.toByteArray())
                || !original.matchesOriginalOwner(owner.getOwnerId(), owner.getOwnerIncarnation(),
                        owner.getFencingToken())
                || !original.executionId().equals(attempt.getQueryOrJobId())
                || !original.taskId().equals(attempt.getTaskId())
                || !original.tenant().equals(request.getSecurity().getTenantId())) {
            throw new IllegalArgumentException("SDK allocation differs from its exact issued task");
        }
    }

    private static void requireOriginalOutput(TaskRequest request, TaskAdmissionSealRequest seal,
            OriginalSdkWriteIssuance original) {
        var write = request.getExecutionOptions().getWrite();
        var connector = write.getOutputBinding().getConnector();
        var catalog = connector.getCatalog();
        var deployment = original.deployment();
        var encoded = connector.getOutputHandle();
        var checksum = ProtocolChecksums.sha256(encoded.getPayload());
        var digest = HexFormat.of().formatHex(checksum.getDigest().toByteArray());
        var generation = HexFormat.of().formatHex(seal.getCanonicalRequestChecksum().getDigest().toByteArray());
        if (!original.format().equals(catalog.getConnectorProvider())
                || !deployment.catalog().equals(catalog.getCatalogName())
                || !deployment.incarnation().equals(catalog.getCatalogIncarnationId())
                || deployment.revision() != catalog.getCatalogRevision()
                || !write.getTargetTable().equals(deployment.catalog() + "." + original.qualifiedTable())
                || !checksum.equals(encoded.getPayloadChecksum())
                || !Sha256Digests.equalSha256(original.outputHandleSha256(), digest)
                || !Sha256Digests.equalSha256(original.generation(), generation)) {
            throw new IllegalArgumentException("SDK allocation differs from its exact connector output");
        }
    }

    static PhysicalWriteIssuance projectNative(TaskRequest request) {
        var write = request.getExecutionOptions().getWrite();
        if (!write.getOutputBinding().hasPhysical()) return null;
        var allocation = write.getOutputBinding().getPhysical();
        if (allocation.getFilesCount() != 1 || !allocation.getFiles(0).getTaskAttempt().equals(request.getAttempt())) {
            throw new IllegalArgumentException("Physical issuance requires the exact attempt-bound file");
        }
        var file = allocation.getFiles(0);
        var catalog = allocation.getCatalog();
        var hex = HexFormat.of();
        return new PhysicalWriteIssuance(request.getSecurity().getTenantId(), catalog.getConnectorProvider(),
                catalog.getCatalogName(), catalog.getCatalogIncarnationId(), catalog.getCatalogRevision(),
                write.getTargetTable(), hex.formatHex(allocation.getOutputHandle().getPayloadChecksum()
                        .getDigest().toByteArray()), allocation.getBaseSnapshotId(), allocation.getWriteId(),
                allocation.getGeneration(), file.getOpaqueLocation(),
                hex.formatHex(file.getAllocationChecksum().getDigest().toByteArray()));
    }

}
