package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.task.CanonicalTaskRequests;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.function.LongSupplier;

/** Builds one bounded original Worker admission through the shared placement service. */
@Internal
public final class WorkerCompactionAdmissionSelector implements WorkerCompactionStageExecutor.AdmissionSelector {
    private final WorkerSelector workers;
    private final QualifiedGrantPolicy grants;
    private final ExecutionAnchor owner;
    private final SecurityContext security;
    private final Instant deadline;
    private final LongSupplier controlEpoch;
    private final Clock clock;

    /** The host must supply a positive per-request deployment qualification and resource grant. */
    public WorkerCompactionAdmissionSelector(WorkerSelector workers, QualifiedGrantPolicy grants,
            ExecutionAnchor owner, SecurityContext security, Instant deadline, LongSupplier controlEpoch,
            Clock clock) {
        this.workers = Objects.requireNonNull(workers);
        this.grants = Objects.requireNonNull(grants);
        this.owner = Objects.requireNonNull(owner);
        this.security = Objects.requireNonNull(security);
        this.deadline = Objects.requireNonNull(deadline);
        this.controlEpoch = Objects.requireNonNull(controlEpoch);
        this.clock = Objects.requireNonNull(clock);
    }

    @Override
    public Optional<WorkerCompactionStageDispatcher.Admission> select(CompactionStageCodec.Work work) {
        if (!deadline.isAfter(clock.instant())) {
            throw new IllegalStateException("Compaction run admission deadline expired");
        }
        try {
            var selected = workers.selectMatching(security.getTenantId(),
                    worker -> grants.grant(worker, security, work).isPresent());
            // Recheck the original exact deployment/resource policy after the actual placement.
            var grant = grants.grant(selected, security, work);
            if (grant.isEmpty()) return Optional.empty();
            var request = request(work, owner, security, deadline.toEpochMilli(),
                    controlEpoch.getAsLong(), selected.workerExecutionIdentity(), grant.orElseThrow());
            return Optional.of(new WorkerCompactionStageDispatcher.Admission(request, selected));
        } catch (NoAvailableWorkerException unavailable) {
            return Optional.empty();
        }
    }

    static SubmitTaskRequest request(CompactionStageCodec.Work work, ExecutionAnchor owner,
            SecurityContext security, long deadlineMs, long controlEpoch,
            WorkerExecutionIdentity worker, StageResourceGrant grant) {
        var original = work.attempt();
        if (!original.plan().run().runId().toString().equals(owner.executionId())) {
            throw new IllegalArgumentException("Compaction task grant differs from its original maintenance run");
        }
        String taskId = CompactionWorkerTaskAuthority.taskId(original.attemptId());
        var attempt = TaskAttemptDescriptor.of(1, 0);
        var request = TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId()).setTaskId(taskId)
                        .setPlanEpoch(attempt.planEpoch()).setAttemptId(attempt.attemptId())
                        .setFencingToken(attempt.fencingToken()).setControlEpoch(controlEpoch)
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                                .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()))
                        .setWorkerExecutionIdentity(worker.toProto()))
                .setTaskKind(TaskKind.TASK_KIND_COMPACT_STAGE).setSecurity(security)
                .setResourceGrant(grant.toBuilder().setGrantId(taskId + ":stage"))
                .setDeadlineEpochMs(deadlineMs).setCompactionStage(CompactionStageCodec.encode(work)).build();
        // Neither the ordinary Native query grant nor a format name can substitute for a
        // resource grant covering this exact bounded group.
        CanonicalTaskRequests.validateForAdmission(request);
        if (request.getSerializedSize() > CompactionWorkerTaskAuthority.MAX_STAGE_REQUEST_BYTES) {
            throw new IllegalArgumentException("Compaction request exceeds the bounded durable control envelope");
        }
        return SubmitTaskRequest.from(request);
    }

    /**
     * Deployment-aware admission supplied by the host. Empty means this exact Worker cannot
     * execute the exact group within its current physical capability and resource budget.
     */
    @FunctionalInterface
    public interface QualifiedGrantPolicy {
        Optional<StageResourceGrant> grant(WorkerInfo worker, SecurityContext security, CompactionStageCodec.Work work);
    }
}
