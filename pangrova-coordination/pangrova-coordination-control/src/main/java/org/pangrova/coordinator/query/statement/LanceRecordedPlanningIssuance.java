package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.UUID;

/** Prepares one stable journal event for the read-only planning job, never a rewrite or publication task. */
@Internal
public record LanceRecordedPlanningIssuance(TaskStateEvent event, TaskAdmissionSealRequest seal) {
    public LanceRecordedPlanningIssuance {
        Objects.requireNonNull(event);
        Objects.requireNonNull(seal);
        if (event.issuance() == null || !event.taskId().equals(seal.getAttempt().getTaskId())
                || !event.queryId().equals(seal.getAttempt().getQueryOrJobId())
                || !java.security.MessageDigest.isEqual(event.issuance().admissionSeal(), seal.toByteArray())) {
            throw new IllegalArgumentException("Planning event differs from its original task seal");
        }
    }

    /** Freeze the original exact admission; caller must durably commit and resolve it before contacting the Worker. */
    public static LanceRecordedPlanningIssuance freeze(LanceRecordedPlanningCommand command,
            ExecutionAnchor owner, WorkerInfo alreadyQualified, TaskAttemptId stamped, long deadlineEpochMs) {
        var executionId = command.run().toString();
        var local = alreadyQualified.workerExecutionIdentity();
        var stampedOwner = stamped.getExecutionOwner();
        if (!owner.executionId().equals(executionId) || !executionId.equals(stamped.getQueryOrJobId())
                || !owner.ownerId().equals(stampedOwner.getOwnerId())
                || !owner.ownerIncarnation().equals(stampedOwner.getOwnerIncarnation())
                || owner.fencingToken() != stampedOwner.getFencingToken()
                || deadlineEpochMs > owner.expiresAt().toEpochMilli() || alreadyQualified.copyTaskTlsPort() <= 0
                || local == null || !local.toProto().equals(stamped.getWorkerExecutionIdentity())) {
            throw new IllegalArgumentException("Recorded planning requires its exact admitted execution and Worker");
        }
        var seal = command.seal(stamped, deadlineEpochMs);
        var eventId = UUID.nameUUIDFromBytes(("pangrova.lance.recorded-planning-issuance.v1:" + executionId)
                .getBytes(StandardCharsets.UTF_8));
        var context = new JournalEventContext(eventId, owner.acquiredAt().toEpochMilli(), owner.ownerId());
        var durable = new TaskIssuance(alreadyQualified.host(), alreadyQualified.copyTaskTlsPort(),
                owner.ownerIncarnation(), owner.fencingToken(), seal.toByteArray(), null, null,
                new TaskIssuance.DrainIdentity(Sha256Digests.sha256Hex(stamped.toByteArray()), false));
        return new LanceRecordedPlanningIssuance(new TaskStateEvent(context, executionId, command.taskId(),
                alreadyQualified.workerId(), "SCHEDULED", stamped.getStageId(), 0, durable), seal);
    }
}
