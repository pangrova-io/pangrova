package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionStageReadBudget;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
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
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/** Builds one bounded original Worker admission through the shared placement service. */
@Internal
public final class WorkerCompactionAdmissionSelector implements WorkerCompactionStageExecutor.AdmissionSelector {
    private static final int MAX_GROUP_PROBES = 256;
    private static final int MAX_REJECTED_PER_GROUP = 256;
    private final WorkerSelector workers;
    private final TaskDispatcher transport;
    // The scheduler visits at most one bounded page. Retain only a bounded rotating set
    // of negative observations, never a qualification grant or a cluster-wide inventory.
    private final java.util.Map<java.util.UUID, java.util.Set<WorkerExecutionIdentity>> rejected =
            new java.util.LinkedHashMap<>();
    private final QualifiedGrantPolicy grants;
    private final Optional<CompactionStageReadBudget> stageReads;
    private final AdmissionContext admission;
    private final LongSupplier controlEpoch;
    private final Clock clock;

    /** Already built immutable protocol policy and the exact original execution lifetime. */
    private record AdmissionContext(ExecutionAnchor owner, SecurityContext security, Instant deadline) {}

    /** The host must supply a positive per-request deployment qualification and resource grant. */
    public WorkerCompactionAdmissionSelector(WorkerSelector workers, TaskDispatcher transport,
            QualifiedGrantPolicy grants, ExecutionAnchor owner, SecurityContext security, Instant deadline,
            LongSupplier controlEpoch, Clock clock) {
        this(workers, transport, grants, owner, security, deadline, controlEpoch, clock, Optional.empty());
    }

    WorkerCompactionAdmissionSelector(WorkerSelector workers, TaskDispatcher transport,
            QualifiedGrantPolicy grants, ExecutionAnchor owner, SecurityContext security, Instant deadline,
            LongSupplier controlEpoch, Clock clock, Optional<CompactionStageReadBudget> stageReads) {
        this.stageReads = Objects.requireNonNull(stageReads);
        this.workers = Objects.requireNonNull(workers);
        this.transport = Objects.requireNonNull(transport);
        this.grants = Objects.requireNonNull(grants);
        admission = new AdmissionContext(Objects.requireNonNull(owner), Objects.requireNonNull(security),
                Objects.requireNonNull(deadline));
        this.controlEpoch = Objects.requireNonNull(controlEpoch);
        this.clock = Objects.requireNonNull(clock);
    }

    @Override
    public synchronized Optional<WorkerCompactionStageDispatcher.Admission> select(CompactionStageCodec.Work work) {
        if (!admission.deadline().isAfter(clock.instant())) {
            throw new IllegalStateException("Compaction run admission deadline expired");
        }
        var security = admission.security();
        var attempt = work.attempt().attemptId();
        var excluded = priorRejections(attempt);
        try {
            Predicate<StageResourceGrant> coversOriginalReads = grant -> stageReads.isEmpty()
                    || stageReads.orElseThrow().coveredBy(work.attempt(), grant.getObjectStoreReadBytes());
            var candidates = grants.forPlacement(security, work);
            var selected = workers.selectMatching(security.getTenantId(),
                    worker -> !excluded.contains(worker.workerExecutionIdentity())
                            && candidates.apply(worker).filter(coversOriginalReads).isPresent());
            // Recheck the original exact deployment/resource policy after the actual placement.
            var grant = grants.grant(selected, security, work).filter(coversOriginalReads);
            if (grant.isEmpty()) return Optional.empty();
            var request = request(work, admission.owner(), security, admission.deadline().toEpochMilli(),
                    controlEpoch.getAsLong(), selected.workerExecutionIdentity(), grant.orElseThrow());
            // A process can have registered Native capabilities but not this format's
            // exact installed Worker resources. Do not persist issuance until it qualifies.
            if (!transport.qualifyCompactionStage(request, selected)) {
                if (excluded.size() >= MAX_REJECTED_PER_GROUP) excluded.clear();
                excluded.add(selected.workerExecutionIdentity());
                return Optional.empty();
            }
            rejected.remove(attempt);
            return Optional.of(new WorkerCompactionStageDispatcher.Admission(request, selected));
        } catch (NoAvailableWorkerException unavailable) {
            // Every candidate was observed unavailable. Reconsider live membership on a later visit.
            rejected.remove(attempt);
            return Optional.empty();
        }
    }

    private java.util.Set<WorkerExecutionIdentity> priorRejections(java.util.UUID attempt) {
        if (!rejected.containsKey(attempt) && rejected.size() >= MAX_GROUP_PROBES) {
            rejected.remove(rejected.keySet().iterator().next());
        }
        return rejected.computeIfAbsent(attempt, ignored -> new java.util.HashSet<>());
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

        /** One candidate scan only. The selected Worker is always qualified again through grant. */
        default Function<WorkerInfo, Optional<StageResourceGrant>> forPlacement(
                SecurityContext security, CompactionStageCodec.Work work) {
            return worker -> grant(worker, security, work);
        }
    }
}
