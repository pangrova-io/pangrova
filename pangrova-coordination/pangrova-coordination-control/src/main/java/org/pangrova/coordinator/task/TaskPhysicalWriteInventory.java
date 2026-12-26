package org.pangrova.coordinator.task;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.OriginalSdkWriteIssuance;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.protocol.catalog.LanceOrdinaryFilePlan;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.query.api.journal.ManagedSourceReadSet;

import java.util.HexFormat;
import java.util.Objects;
import java.util.List;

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
                original.uri(), original.allocationSha256(),
                original.uris().size() == 1 ? List.of() : original.uris());
    }

    private static void requireOriginalAttempt(TaskRequest request, TaskAdmissionSealRequest seal,
            OriginalSdkWriteIssuance original) {
        var output = originalBinding(request, original);
        var attempt = seal.getAttempt();
        var owner = attempt.getExecutionOwner();
        if (!output.hasConnector()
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
        var connector = originalBinding(request, original).getConnector();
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
                || (request.getTaskKind() == TaskKind.TASK_KIND_WRITE && !request.getExecutionOptions().getWrite()
                        .getTargetTable().equals(deployment.catalog() + "." + original.qualifiedTable()))
                || !checksum.equals(encoded.getPayloadChecksum())
                || !Sha256Digests.equalSha256(original.outputHandleSha256(), digest)
                || !Sha256Digests.equalSha256(original.generation(), generation)) {
            throw new IllegalArgumentException("SDK allocation differs from its exact connector output");
        }
    }

    private static org.pangrova.protocol.v2.WriteOutputBinding originalBinding(TaskRequest request,
            OriginalSdkWriteIssuance original) {
        if (request.getTaskKind() != original.originalTaskKind()) {
            throw new IllegalArgumentException("SDK allocation differs from its original execution kind");
        }
        if (request.getTaskKind() == TaskKind.TASK_KIND_WRITE) {
            return request.getExecutionOptions().getWrite().getOutputBinding();
        }
        if (request.getTaskKind() == TaskKind.TASK_KIND_CDC_INGEST) {
            var source = request.getCdcIngest();
            original.requireCdcSource(source);
            return source.getWrite();
        }
        throw new IllegalArgumentException("SDK allocation differs from its exact issued task");
    }

    /** Exact authoritative write-parent root; existing ordinary Lance read memberships are preserved. */
    public static ManagedSourceReadSet projectSdkReadRoots(TaskRequest request, OriginalSdkWriteAdmission admission,
            ManagedSourceReadSet ordinary) {
        org.pangrova.protocol.catalog.PaimonAppendSelection selected = null;
        if (admission instanceof OriginalSdkWriteAdmission.PaimonAppend paimon) {
            selected = paimon.selection();
        }
        if (selected == null || selected.parent().isEmpty()) return ordinary;
        var parent = selected.parent().orElseThrow();
        var root = parent.root();
        var deployment = root.deployment();
        String attempt = Sha256Digests.sha256Hex(request.getAttempt().toByteArray());
        if (ordinary != null && (!attempt.equals(ordinary.attemptSha256())
                || !ordinary.paimonMemberships().isEmpty())) {
            throw new IllegalArgumentException("SDK write parent differs from the supported ordinary task read cohort");
        }
        var member = new ManagedSourceReadSet.PaimonMembership(deployment.catalog(), deployment.incarnation(),
                deployment.revision(), root.tenant(), root.tableUuid(), root.branch(), root.schema(), root.table(),
                root.scope().tableRoot(), root.scope().namespaceId(), root.schemaId(), root.schemaFingerprint(),
                parent.revision(), parent.snapshot(), parent.fingerprint(), parent.requestSha256(),
                parent.membershipSha256(), parent.memberCount(),
                selected.parentSchemaUri(), selected.parentSeedSha256());
        return new ManagedSourceReadSet(attempt, ordinary == null ? List.of() : ordinary.memberships(),
                List.of(member));
    }

    /** Same exact original Native physical write projection used by task issuance and selected source evidence. */
    public static PhysicalWriteIssuance projectNative(TaskRequest request) {
        if (request.getTaskKind() == TaskKind.TASK_KIND_CDC_INGEST && request.getCdcIngest().hasRealtimeOutput()) {
            return org.pangrova.protocol.catalog.RealtimeEventTaskContract.inventory(request);
        }
        var write = request.getExecutionOptions().getWrite();
        if (write.getOutputBinding().hasLance() && write.getOutputBinding().getLance().hasOrdinaryFile()) {
            return LanceOrdinaryFilePlan.inventory(request);
        }
        if (write.getOutputBinding().hasLance() && write.getOutputBinding().getLance().hasOriginalInputTask()) {
            var issued = OriginalArrowInputTaskPlan.require(request);
            var lance = write.getOutputBinding().getLance();
            var catalog = lance.getCatalog();
            var hex = HexFormat.of();
            return new PhysicalWriteIssuance(request.getSecurity().getTenantId(), catalog.getConnectorProvider(),
                    catalog.getCatalogName(), catalog.getCatalogIncarnationId(), catalog.getCatalogRevision(),
                    write.getTargetTable(), hex.formatHex(lance.getOutputHandle().getPayloadChecksum()
                            .getDigest().toByteArray()), lance.getExpectedReadVersion(), lance.getWriteId(),
                    lance.getGeneration(), issued.getObjectUris(0),
                    hex.formatHex(ProtocolChecksums.sha256(issued.toByteArray()).getDigest().toByteArray()),
                    issued.getObjectUrisCount() == 1 ? List.of() : issued.getObjectUrisList());
        }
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
