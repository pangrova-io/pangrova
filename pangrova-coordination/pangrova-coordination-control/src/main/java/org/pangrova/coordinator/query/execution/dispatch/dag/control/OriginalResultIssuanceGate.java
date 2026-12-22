package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.query.execution.dispatch.shuffle.ExchangeSourceBuilder;
import org.pangrova.coordinator.query.stage.StageEdge;
import org.pangrova.execution.api.deadline.StageTaskDeadline;
import org.pangrova.execution.api.enums.TaskPurpose;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.api.stage.TaskStage;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.execution.context.TaskRequestFactory;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.protocol.catalog.OriginalResultReadIntent;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.ExchangeInputBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.shuffle.api.coordinator.RecoveredShuffleRoutes;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.api.session.QuerySession;

import java.time.Instant;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Replaces only the journal commit for an authenticated prepared OUTPUT; normal Worker routing remains shared. */
@Internal
public final class OriginalResultIssuanceGate {
    private final LiveReadCheckpointJournal journal;
    private final ExecutionAnchor claim;
    private final String tenant;
    private final QueryAcceptanceRequest retry;
    private final Checkpoint checkpoint;
    private final StageExecutionContext.Live execution;
    private final UnissuedQueryResultFrontier frontier;
    private final Map<String, RecoveredShuffleRoutes> routes;

    OriginalResultIssuanceGate(LiveReadCheckpointJournal journal, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry, Checkpoint checkpoint,
            LiveQueryResultRecoveryPreparation.VerifiedInputs verified, QuerySession authenticatedSession) {
        this.journal = Objects.requireNonNull(journal);
        this.claim = Objects.requireNonNull(claim);
        this.tenant = Objects.requireNonNull(tenant);
        this.retry = Objects.requireNonNull(retry);
        this.checkpoint = Objects.requireNonNull(checkpoint);
        this.frontier = verified.frontier();
        this.routes = verified.routes();
        this.execution = new StageExecutionContext.Live(authenticatedSession);
        if (!claim.executionId().equals(execution.executionId()) || !tenant.equals(execution.tenantId())
                || !retry.principal().equals(execution.principal())) {
            throw new IllegalArgumentException("Recovered output must use the original authenticated query identity");
        }
    }

    /** Lease renewal may advance expiry, but may never substitute an owner, incarnation or fence. */
    public boolean ownsExecution(ExecutionAnchor live) {
        return claim.executionId().equals(live.executionId()) && claim.ownerId().equals(live.ownerId())
                && claim.ownerIncarnation().equals(live.ownerIncarnation())
                && claim.fencingToken() == live.fencingToken();
    }

    /** Creates bookkeeping for the original result only; it cannot schedule or rerun upstream stages. */
    public org.pangrova.coordinator.query.stage.StageDAG originalResultDag() {
        return org.pangrova.coordinator.query.stage.StageDAG.singleRecoveredResult(
                execution.executionId(), frontier.terminal());
    }

    /** Uses the original fresh authenticated compilation context, not a synthetic session. */
    public StageExecutionContext.Live execution() { return execution; }

    /** The admitted tenant and fixed original result width used by ordinary Worker placement. */
    public String tenantId() { return tenant; }

    public int partitionCount() { return frontier.terminal().parallelism(); }

    /** Sizes placement using complete, original provider byte counts rather than a guessed payload. */
    public long partitionWork(int partition) {
        long bytes = 0;
        for (var input : frontier.inputs()) {
            var original = input.receipt().partitions().get(partition);
            if (original == null) throw new IllegalArgumentException("Original Shuffle partition is missing");
            bytes = Math.addExact(bytes, original.bytes());
        }
        return bytes;
    }

    /** Builds the unissued result through the same Native task factory as ordinary live SQL. */
    public SubmitTaskRequest preparePartition(
            int partition, StageResourceGrant grant, StageTaskDeadline workerDeadline, Instant now) {
        var terminal = frontier.terminal();
        var deadline = new StageTaskDeadline(
                Math.min(workerDeadline.epochMillis(), claim.expiresAt().toEpochMilli()), now);
        // An untouched terminal has never incremented the ordinary generation-zero plan epoch.
        var request = TaskRequestFactory.buildLeafTaskRequest(new TaskRequestFactory.LeafTask(execution,
                new TaskRequestFactory.FrozenStagePlan(terminal.serializedPlan().planBytes()),
                new TaskStage(terminal.stageId(), TaskPurpose.OUTPUT), partition, grant,
                originalPartitionInputs(partition), null, List.of(), deadline,
                TaskAttemptDescriptor.of(1, 0), List.of(), null, terminal.resultColumnTypes()));
        requireResult(request);
        return request;
    }

    /** Binds the original nonadaptive physical partition before the shared Worker grant boundary. */
    public List<ExchangeInputBinding> originalPartitionInputs(int partition) {
        var owner = executionOwner();
        return frontier.inputs().stream().map(original -> {
            var transfer = original.edge();
            var edge = new StageEdge(transfer.upstreamStageId(), transfer.downstreamStageId(), transfer.shuffleType(),
                    transfer.distributionKeys(), transfer.exchangeId(), transfer.partitionCount(),
                    transfer.batchSerde(), transfer.requireComplete());
            return ExchangeSourceBuilder.recoveredOriginalPartition(
                    original.receipt(), edge, owner, routes.get(edge.exchangeId()), partition);
        }).toList();
    }

    /** Validates the full unchanged physical result cohort before any Worker grant is requested. */
    public void requireCompleteCohort(List<SubmitTaskRequest> candidates) {
        int partitions = frontier.terminal().parallelism();
        if (candidates.size() != partitions) {
            throw new IllegalArgumentException("Recovery requires every original result partition");
        }
        var seen = new BitSet(partitions);
        for (var candidate : candidates) {
            int partition = candidate.taskRequest().getAttempt().getPartitionId();
            if (partition < 0 || partition >= partitions || seen.get(partition)) {
                throw new IllegalArgumentException("Recovery changed the original result partition roster");
            }
            requireResult(candidate);
            seen.set(partition);
        }
    }

    /** Asserts that the actual prepared Worker request is the selected source-free original result stage. */
    public void requireResult(SubmitTaskRequest candidate) {
        var request = candidate.taskRequest();
        var attempt = request.getAttempt();
        requireOriginalIdentity(request);
        requireOriginalResultShape(request, candidate.copySourceRead() != null);
        var expected = originalPartitionInputs(attempt.getPartitionId());
        var actual = request.getExchangeInputsList();
        if (actual.size() != expected.size()) {
            throw new IllegalArgumentException("Recovered result lacks its exact original external exchange inputs");
        }
        for (int index = 0; index < actual.size(); index++) {
            var binding = actual.get(index);
            var original = expected.get(index);
            var canonical = original.toBuilder().setExternal(original.getExternal().toBuilder()
                    .setDeadlineEpochMs(request.getDeadlineEpochMs())).build();
            // The shared task grant binder is the only step allowed to add a read capability.
            if (!binding.hasExternal() || !binding.toBuilder().setExternal(binding.getExternal().toBuilder()
                    .clearReadCapability()).build().equals(canonical)) {
                throw new IllegalArgumentException("Recovered result changed an original Shuffle binding");
            }
        }
    }

    /** Projects the intended read-only physical cohort for the original journal before grant acquisition. */
    public OriginalResultReadIntent readIntent(List<SubmitTaskRequest> candidates) {
        requireCompleteCohort(candidates);
        var requests = candidates.stream().map(SubmitTaskRequest::taskRequest).toList();
        requests.forEach(request -> requireControlStamp(request.getAttempt()));
        return OriginalResultReadIntent.fromBoundRequests(requests);
    }

    /** Reserves the whole read cohort before asking the provider for any Worker capability. */
    public void reserveReadIntent(List<SubmitTaskRequest> candidates) {
        try {
            var intent = readIntent(candidates).encode();
            if (!journal.prepareRecoveredReadIntent(claim, tenant, retry, checkpoint, intent)) {
                throw new IllegalStateException("Original result read intent was not durably reserved");
            }
        } catch (java.io.IOException malformed) {
            throw new java.io.UncheckedIOException("Cannot encode the original result read intent", malformed);
        }
    }

    /** Checks the exact current Worker control stamp after binding, before persisting an issuance seal. */
    public void requireBoundResult(SubmitTaskRequest candidate) {
        requireResult(candidate);
        var request = candidate.taskRequest();
        requireControlStamp(request.getAttempt());
        for (var binding : request.getExchangeInputsList()) {
            var capability = binding.getExternal().getReadCapability();
            if (capability.getToken().isEmpty() || capability.getExpiresAtEpochMs() < request.getDeadlineEpochMs()) {
                throw new IllegalArgumentException("Recovered result requires its bounded Worker read capability");
            }
        }
    }

    private void requireControlStamp(org.pangrova.protocol.v2.TaskAttemptId attempt) {
        if (!attempt.getExecutionOwner().equals(executionOwner()) || attempt.getControlEpoch() <= 0
                || !attempt.hasWorkerExecutionIdentity()) {
            throw new IllegalArgumentException("Recovered result has no current Worker control identity");
        }
    }

    private ExecutionOwnerIdentity executionOwner() {
        return ExecutionOwnerIdentity.newBuilder().setOwnerId(claim.ownerId())
                .setOwnerIncarnation(claim.ownerIncarnation()).setFencingToken(claim.fencingToken()).build();
    }

    private void requireOriginalIdentity(TaskRequest request) {
        var attempt = request.getAttempt();
        if (!claim.executionId().equals(attempt.getQueryOrJobId())
                || attempt.getStageId() != frontier.terminal().stageId()
                || attempt.getPlanEpoch() != 1 || attempt.getAttemptId() != 0
                || request.getDeadlineEpochMs() <= 0
                || request.getDeadlineEpochMs() > claim.expiresAt().toEpochMilli()
                || !tenant.equals(request.getSecurity().getTenantId())
                || !retry.principal().equals(request.getSecurity().getPrincipal())) {
            throw new IllegalArgumentException("Recovered output changed its authenticated execution identity");
        }
    }

    private void requireOriginalResultShape(TaskRequest request, boolean copySource) {
        if (request.getTaskKind() != TaskKind.TASK_KIND_READ || !isSourceFreeTask(request, copySource)
                || !request.getExecutionOptions().getDirectResultOutput()
                || request.getExecutionOptions().hasWrite() || request.getExecutionOptions().hasShuffle()
                || !request.getResultColumnTypesList().equals(frontier.terminal().resultColumnTypes())
                || !Arrays.equals(request.getSubstraitPlan().toByteArray(),
                        frontier.terminal().serializedPlan().planBytes())) {
            throw new IllegalArgumentException("Recovery dispatch differs from its source-free original result");
        }
    }

    private static boolean isSourceFreeTask(TaskRequest request, boolean copySource) {
        return !copySource && request.getSplitsCount() == 0 && request.getSchemaDescriptorsCount() == 0
                && request.getOperatorBindingsCount() == 0 && request.getInitialRuntimeFiltersCount() == 0
                && request.getBuildKeyOrdinalsCount() == 0 && request.getWorkerLocalStorageBindingsCount() == 0
                && !request.hasWorkerLocalCopyInput() && !request.hasCopySourceStagingCommandSha256()
                && !request.hasCdcIngest() && !request.hasCompactionStage()
                && request.getSourceManifestSha256().isEmpty();
    }

    /** Commits immutable task seals before entering the shared HTTP dispatch boundary. */
    public void record(List<TaskStateEvent> cohort) {
        if (!journal.issueRecoveredResult(claim, tenant, retry, checkpoint,
                frontier.terminal().stageId(), cohort)) {
            throw new IllegalStateException("Original result journal could not confirm unissued recovered output");
        }
    }
}
