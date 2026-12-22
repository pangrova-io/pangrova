package org.pangrova.coordinator.query.statement;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDispatch;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/** Journals the exact private control task after V51 issuance, before dispatch to its registered Worker. */
final class LanceFinalizationTaskIssuance {
    private LanceFinalizationTaskIssuance() {}

    static TaskStateEvent freeze(FinalizationDispatch dispatch, SourcePrepareInvocation issued,
            WorkerInfo registered) {
        var lease = dispatch.lease();
        var owner = lease.owner();
        lease.requireLocal(registered.workerId(), registered.workerExecutionIdentity());
        if (!dispatch.privateEndpoint().toASCIIString().equals(issued.workerEndpoint())
                || !dispatch.reservation().fingerprint().equals(issued.fingerprint())) {
            throw new IllegalArgumentException("Finalization task does not use its durable SDK invocation");
        }
        var command = LanceCompactionFinalCommand.from(lease.role(), issued);
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId()).setTaskId(command.taskId())
                .setPlanEpoch(1).setFencingToken(1).setControlEpoch(lease.controlEpoch())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()))
                .setWorkerExecutionIdentity(registered.workerExecutionIdentity().toProto()).build();
        var seal = command.seal(attempt, lease);
        var eventId = UUID.nameUUIDFromBytes(("pangrova.lance.finalization-issuance.v1:" + command.taskId())
                .getBytes(StandardCharsets.UTF_8));
        var context = new JournalEventContext(eventId, owner.acquiredAt().toEpochMilli(), owner.ownerId());
        var durable = new TaskIssuance(registered.host(), registered.httpPort(),
                owner.ownerIncarnation(), owner.fencingToken(), seal.toByteArray(), null, null,
                new TaskIssuance.DrainIdentity(Sha256Digests.sha256Hex(attempt.toByteArray()), false));
        return new TaskStateEvent(context, owner.executionId(), command.taskId(), registered.workerId(),
                "SCHEDULED", attempt.getStageId(), 0, durable);
    }
}
