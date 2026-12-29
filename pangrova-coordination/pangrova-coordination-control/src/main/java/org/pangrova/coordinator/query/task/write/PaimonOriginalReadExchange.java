package org.pangrova.coordinator.query.task.write;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonTaskReadAccess;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.protocol.http.PaimonOriginalReadReply;
import org.pangrova.protocol.http.PaimonOriginalReadRequest;
import org.pangrova.protocol.rest.task.PaimonOriginalReadWire;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/** Original registered Worker check, all retained reads remain transactions of the same format-owned task. */
@Internal
public final class PaimonOriginalReadExchange {
    private final Function<String, SubmitTaskRequest> tasks;
    private final Function<String, String> assignedWorkers;
    private final Function<TaskRequest, OriginalSdkWriteAdmission.PaimonAppend> reopen;
    private final Optional<PaimonTaskReadAccess> retainedAccess;

    /** Borrow the actual request/assignment tracker and its existing format-owned read port. */
    public PaimonOriginalReadExchange(Function<String, SubmitTaskRequest> tasks,
            Function<String, String> assignedWorkers,
            Function<TaskRequest, OriginalSdkWriteAdmission.PaimonAppend> reopen,
            PaimonTaskReadAccess authority) {
        this(tasks, assignedWorkers, reopen, Optional.of(authority));
    }

    /** An unpublished table can only confirm the original active claim. No parent bytes exist. */
    public static PaimonOriginalReadExchange initial(Function<String, SubmitTaskRequest> tasks,
            Function<String, String> assignedWorkers,
            Function<TaskRequest, OriginalSdkWriteAdmission.PaimonAppend> requireActive) {
        return new PaimonOriginalReadExchange(tasks, assignedWorkers, requireActive, Optional.empty());
    }

    private PaimonOriginalReadExchange(Function<String, SubmitTaskRequest> tasks,
            Function<String, String> assignedWorkers,
            Function<TaskRequest, OriginalSdkWriteAdmission.PaimonAppend> reopen,
            Optional<PaimonTaskReadAccess> retainedAccess) {
        this.tasks = Objects.requireNonNull(tasks);
        this.assignedWorkers = Objects.requireNonNull(assignedWorkers);
        this.reopen = Objects.requireNonNull(reopen);
        this.retainedAccess = retainedAccess;
    }

    /** Reopen only the registered process’s exact active original task, then perform its typed read. */
    public PaimonOriginalReadReply apply(WorkerRegistrationIdentity authenticated, PaimonOriginalReadRequest request)
            throws IOException {
        Objects.requireNonNull(authenticated);
        PaimonOriginalReadWire.require(request);
        var retained = tasks.apply(request.getTaskId());
        if (retained == null) throw new IllegalStateException("Original Paimon task is unavailable");
        var task = retained.taskRequest();
        var process = new WorkerExecutionIdentity(authenticated.admissionDomainId(), authenticated.incarnationId());
        var exact = CanonicalTaskAdmissionSeals.create(task).toByteArray();
        if (task.getTaskKind() != TaskKind.TASK_KIND_WRITE || task.getDeadlineEpochMs() <= System.currentTimeMillis()
                || !task.getAttempt().getTaskId().equals(request.getTaskId())
                || !authenticated.workerId().equals(assignedWorkers.apply(request.getTaskId()))
                || !task.getAttempt().getWorkerExecutionIdentity().equals(process.toProto())
                || !ProtocolChecksums.sha256(exact).getDigest().equals(request.getOriginalSealSha256())) {
            throw new IllegalStateException("Original Paimon task and registered Worker do not agree");
        }
        var original = Objects.requireNonNull(reopen.apply(task));
        if (!original.original().matchesCanonicalSeal(exact)) {
            throw new IllegalStateException("Paimon source differs from its authentic original task");
        }
        if (retainedAccess.isEmpty()) {
            if (!request.hasActive() || original.selection().parent().isPresent()) {
                throw new IllegalStateException("An initial Paimon append has no readable parent or members");
            }
            return PaimonOriginalReadWire.activeReply(request);
        }
        var authority = retainedAccess.orElseThrow();
        if (request.hasActive()) {
            original.requireOriginal(authority);
            return PaimonOriginalReadWire.activeReply(request);
        }
        if (request.hasParent()) return PaimonOriginalReadWire.parentReply(request, original.parent(authority));
        var page = request.getMembers();
        return PaimonOriginalReadWire.membersReply(request,
                original.members(authority, page.getStart(), page.getLimit()));
    }
}
