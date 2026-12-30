package org.pangrova.coordinator.query.task.write;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.protocol.catalog.IcebergTaskReadAccess;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.http.IcebergOriginalReadReply;
import org.pangrova.protocol.http.IcebergOriginalReadRequest;
import org.pangrova.protocol.rest.task.IcebergOriginalReadWire;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.util.Objects;
import java.util.HexFormat;
import java.util.Optional;
import java.util.function.Function;

/** Original registered process and canonical task lookup; only its typed accepted metadata is returned. */
@Internal
public final class IcebergOriginalReadExchange {
    private final Function<String, SubmitTaskRequest> tasks;
    private final Function<String, String> assignedWorkers;
    private final Function<TaskRequest, OriginalSdkWriteAdmission.Iceberg> reopen;
    private final IcebergTaskReadAccess authority;
    private final Optional<Function<TaskRequest, OriginalSdkWriteAdmission.IcebergCdc>> reopenCdc;

    /** Borrow the installed original task tracker and its one existing Iceberg metadata owner. */
    public IcebergOriginalReadExchange(Function<String, SubmitTaskRequest> tasks,
            Function<String, String> assignedWorkers,
            Function<TaskRequest, OriginalSdkWriteAdmission.Iceberg> reopen, IcebergTaskReadAccess authority) {
        this(tasks, assignedWorkers, reopen, authority, Optional.empty());
    }

    /** Explicit original CDC role; ordinary registered metadata reads remain unchanged. */
    public IcebergOriginalReadExchange(Function<String, SubmitTaskRequest> tasks,
            Function<String, String> assignedWorkers,
            Function<TaskRequest, OriginalSdkWriteAdmission.Iceberg> reopen, IcebergTaskReadAccess authority,
            Optional<Function<TaskRequest, OriginalSdkWriteAdmission.IcebergCdc>> reopenCdc) {
        this.tasks = Objects.requireNonNull(tasks);
        this.assignedWorkers = Objects.requireNonNull(assignedWorkers);
        this.reopen = Objects.requireNonNull(reopen);
        this.authority = Objects.requireNonNull(authority);
        this.reopenCdc = Objects.requireNonNull(reopenCdc);
    }

    /** Reopen only the registered worker's exact original active task. */
    public IcebergOriginalReadReply apply(WorkerRegistrationIdentity authenticated, IcebergOriginalReadRequest request)
            throws IOException {
        Objects.requireNonNull(authenticated);
        IcebergOriginalReadWire.require(request);
        var retained = tasks.apply(request.getTaskId());
        if (retained == null) throw new IllegalStateException("Original Iceberg task is unavailable");
        var task = retained.taskRequest();
        var process = new WorkerExecutionIdentity(authenticated.admissionDomainId(), authenticated.incarnationId());
        var exact = CanonicalTaskAdmissionSeals.create(task).toByteArray();
        boolean cdc = request.getCdcOperationCase()
                != IcebergOriginalReadRequest.CdcOperationCase.CDCOPERATION_NOT_SET;
        var kind = cdc ? TaskKind.TASK_KIND_CDC_INGEST : TaskKind.TASK_KIND_WRITE;
        if (task.getTaskKind() != kind || task.getDeadlineEpochMs() <= System.currentTimeMillis()
                || !task.getAttempt().getTaskId().equals(request.getTaskId())
                || !authenticated.workerId().equals(assignedWorkers.apply(request.getTaskId()))
                || !task.getAttempt().getWorkerExecutionIdentity().equals(process.toProto())
                || !ProtocolChecksums.sha256(exact).getDigest().equals(request.getOriginalSealSha256())) {
            throw new IllegalStateException("Original Iceberg task and registered Worker do not agree");
        }
        if (cdc) return cdcReply(task, exact, request);
        var original = Objects.requireNonNull(reopen.apply(task));
        if (!original.allocation().matchesCanonicalSeal(exact)
                || original.allocation().identityPartitions().isPresent()!=request.hasIdentityPartitionAllocationSha256()
                || request.hasIdentityPartitionAllocationSha256() && !request.getIdentityPartitionAllocationSha256()
                        .equals(com.google.protobuf.ByteString.copyFrom(java.util.HexFormat.of()
                                .parseHex(original.allocation().allocationSha256())))) {
            throw new IllegalStateException("Iceberg metadata source differs from the authentic original task");
        }
        var parent = authority.originalParent(original);
        parent.requireAllocation(original.allocation());
        return IcebergOriginalReadWire.parentReply(request, parent);
    }

    private IcebergOriginalReadReply cdcReply(TaskRequest task, byte[] seal, IcebergOriginalReadRequest request)
            throws IOException {
        var format = reopenCdc.orElseThrow(
                () -> new IllegalStateException("Original Iceberg CDC role is not installed"));
        var original = Objects.requireNonNull(format.apply(task));
        if (!original.allocation().matchesCanonicalSeal(seal)) {
            throw new IllegalStateException("Iceberg CDC source differs from the authentic original task");
        }
        if (request.hasCdcParent()) {
            var parent = authority.cdcParent(original);
            parent.parent().requireAllocation(original.allocation().original());
            return IcebergOriginalReadWire.cdcParentReply(request, parent);
        }
        var page = request.getCdcMembers();
        var digest = HexFormat.of().formatHex(page.getParentMembershipSha256().toByteArray());
        return IcebergOriginalReadWire.cdcMembersReply(request,
                authority.cdcMembers(original, digest, page.getStart(), page.getLimit()));
    }
}
