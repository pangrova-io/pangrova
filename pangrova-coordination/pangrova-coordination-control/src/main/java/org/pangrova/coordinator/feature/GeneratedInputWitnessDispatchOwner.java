package org.pangrova.coordinator.feature;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.DispatchCanceller;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.StagePartitionDispatcher;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.deadline.StageTaskDeadline;
import org.pangrova.execution.api.enums.TaskPurpose;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.api.stage.TaskStage;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.execution.context.TaskRequestFactory;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.substrait.GeneratedInputWitnessReadContract;
import org.pangrova.protocol.task.admission.GeneratedInputWitnessTaskRole;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.rest.task.GeneratedInputWitnessProofWire;
import org.pangrova.protocol.rest.task.RetainedBlobResultProofWire;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.task.admission.GeneratedInputWitnessAdmission;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.GeneratedInputWitnessReadDetail;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryDispatchOutcome;
import org.pangrova.query.lifecycle.QueryExecutionPort;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Original task owner for the independently signed generated-input witness. It uses ordinary issuance,
 * actual entered task identity, original grant and existing direct Flight result, never a new public read lease.
 */
@Internal
public final class GeneratedInputWitnessDispatchOwner {
    private final Supplier<WorkerSelector> selectors;
    private final Supplier<TaskDispatcher> transports;
    private final DispatchCanceller canceller;
    private final CoordinatorTaskTracker tracker;
    private final Consumer<List<TaskStateEvent>> journal;
    private final GeneratedInputWitnessTaskRole role;
    private final Clock clock;
    private final ConcurrentHashMap<String, Held> preparing = new ConcurrentHashMap<>();

    public GeneratedInputWitnessDispatchOwner(QueryDispatcher execution, CoordinatorTaskTracker tracker,
            Consumer<List<TaskStateEvent>> journal, GeneratedInputWitnessTaskRole role, Clock clock) {
        this(execution::workerSelector, execution::taskDispatcher,
                new DispatchCanceller(tracker, execution::cancelExactTask), tracker, journal, role, clock);
    }

    GeneratedInputWitnessDispatchOwner(Supplier<WorkerSelector> selectors, Supplier<TaskDispatcher> transports,
            DispatchCanceller canceller, CoordinatorTaskTracker tracker, Consumer<List<TaskStateEvent>> journal,
            GeneratedInputWitnessTaskRole role, Clock clock) {
        this.selectors = Objects.requireNonNull(selectors);
        this.transports = Objects.requireNonNull(transports);
        this.canceller = Objects.requireNonNull(canceller);
        this.tracker = Objects.requireNonNull(tracker);
        this.journal = Objects.requireNonNull(journal);
        this.role = Objects.requireNonNull(role);
        this.clock = Objects.requireNonNull(clock);
    }

    /** A package-private original source hold must obtain the existing generation's durable child execution pin. */
    interface SourceHold {
        void retain(String childExecutionId);
        void requireCurrent();
    }

    private record Held(QueryStateMachine state, SubmitTaskRequest request, WorkerInfo worker,
            GeneratedInputWitnessReadDetail detail, SourceHold source) {}

    QueryExecutionPort.AdmittedRead read(GeneratedInputWitnessReadDetail detail, SourceHold source,
            long deadlineEpochMs) {
        GeneratedInputWitnessReadContract.requireDetail(detail);
        role.requireArtifact(detail.getArtifact());
        return (state, session) -> dispatch(detail, source, deadlineEpochMs, state, session);
    }

    private CompletionStage<QueryDispatchOutcome> dispatch(GeneratedInputWitnessReadDetail detail, SourceHold source,
            long deadlineEpochMs, QueryStateMachine state, QuerySession session) {
        try (var operation = tracker.enterQueryOperation(session.queryId())) {
            if (!role.tenant().equals(session.tenantId()) || !state.hasJournalOwnership() || state.isTerminal()
                    || !state.tryTransition(QueryState.PLANNING)) {
                throw invalid("Generated witness lacks its original tenant and child query ownership");
            }
            var anchor = state.journalGrant();
            long deadline = Math.min(deadlineEpochMs, anchor.expiresAt().toEpochMilli());
            source.retain(session.queryId());
            source.requireCurrent();
            var selector = selectors.get().bindStagePlacement(session.tenantId());
            var worker = selector.selectMatching(session.tenantId(),
                    candidate -> eligible(selector, candidate, detail));
            var offered = selector.computeResourceLimit(1, 1, worker);
            if (!fits(offered, detail) || !role.supports(worker.workerId(), worker.capabilityInventory())) {
                throw invalid("Generated witness lost its selected exact Worker");
            }
            var request = task(session, anchor, detail, offered, deadline, clock.instant());
            if (!state.tryTransition(QueryState.SCHEDULING)) throw invalid("Generated witness child was cancelled");
            state.markReadOnlyTaskExecution();
            state.requireStreamResultBeforeFinish();
            var dispatcher = new StagePartitionDispatcher(transports.get(), canceller, bound -> {
                CanonicalTaskRequests.validateForAdmission(bound.taskRequest());
                return bound;
            }, journal);
            String queryId = session.queryId();
            try {
                var issued = dispatcher.dispatch(request, worker,
                        bound -> enterHeld(queryId, state, bound, worker, detail, source));
                return issued.acknowledgement().thenApply(ack -> {
                    var result = TrainingDatasetReadService.DirectReadResult.require(issued.request(), worker, ack);
                    requireOriginalEndpoint(worker, result.endpoint());
                    return result.admit(state, () -> {
                        source.requireCurrent();
                        return tracker.retainsDirectReadResult(issued.request(), worker);
                    }, () -> true);
                }).whenComplete((ignored, failure) -> preparing.remove(queryId));
            } catch (RuntimeException failure) {
                preparing.remove(queryId);
                throw failure;
            }
        }
    }

    void enterHeld(String queryId, QueryStateMachine state, SubmitTaskRequest bound, WorkerInfo worker,
            GeneratedInputWitnessReadDetail detail, SourceHold source) {
        source.requireCurrent();
        role.requireArtifact(detail.getArtifact());
        GeneratedInputWitnessAdmission.requireOriginal(bound.taskRequest(), role.tenant(),
                bound.taskRequest().getSecurity().getPrincipal(), worker.workerExecutionIdentity(),
                detail.getArtifact());
        if (state.isTerminal()
                || preparing.putIfAbsent(queryId, new Held(state, bound, worker, detail, source)) != null) {
            throw invalid("Generated witness already entered or retired");
        }
    }

    /** Only the already entered exact task may prove its held original read over the registered mTLS custody port. */
    public TaskFileCustodyReply prove(WorkerExecutionIdentity peer, TaskFileCustodyRequest proof,
            TaskRequest retained) {
        var wire = GeneratedInputWitnessProofWire.require(proof);
        String child = retained.getAttempt().getQueryOrJobId();
        try (var operation = tracker.enterQueryOperation(child)) {
            var held = requireHeld(child, peer, wire, retained);
            held.source().requireCurrent();
            var facts = GeneratedInputWitnessProofWire.facts(held.detail());
            if (held != requireHeld(child, peer, wire, retained)) {
                throw invalid("Original generated witness changed during proof");
            }
            return GeneratedInputWitnessProofWire.reply(wire, facts);
        }
    }

    private Held requireHeld(String child, WorkerExecutionIdentity peer, TaskFileCustodyRequest wire,
            TaskRequest retained) {
        var held = preparing.get(child);
        var entered = tracker.enteredGeneratedWitnessReadTarget(child, wire.getTaskId());
        if (held == null || entered == null || held.state().isTerminal()
                || retained.getDeadlineEpochMs() <= clock.millis()
                || !held.request().taskRequest().equals(retained) || !entered.request().taskRequest().equals(retained)
                || !peer.equals(entered.worker().workerExecutionIdentity())
                || !peer.equals(held.worker().workerExecutionIdentity())
                || !role.supports(entered.worker().workerId(), entered.worker().capabilityInventory())
                || !wire.getOriginalSealSha256().equals(RetainedBlobResultProofWire.taskSealSha256(retained))) {
            throw invalid("Generated witness has no exact currently entered original owner");
        }
        role.requireArtifact(held.detail().getArtifact());
        GeneratedInputWitnessAdmission.requireOriginal(retained, role.tenant(),
                held.request().taskRequest().getSecurity().getPrincipal(), peer, held.detail().getArtifact());
        return held;
    }

    private boolean eligible(WorkerSelector selector, WorkerInfo candidate, GeneratedInputWitnessReadDetail detail) {
        try {
            return role.supports(candidate.workerId(), candidate.capabilityInventory())
                    && candidate.resultServerPort() > 0
                    && candidate.capabilityInventory().getImmutableArtifactCacheCapacityBytes()
                            >= detail.getObjectReadBytes()
                    && fits(selector.computeResourceLimit(1, 1, candidate), detail);
        } catch (NoAvailableWorkerException departed) {
            return false;
        }
    }

    static void requireOriginalEndpoint(WorkerInfo worker, ResultEndpoint endpoint) {
        if (endpoint == null || !worker.host().equals(endpoint.host()) || worker.resultServerPort() <= 0
                || worker.resultServerPort() != endpoint.port()
                || !ResultProtocol.GRPC_TLS.value().equals(endpoint.protocol())) {
            throw invalid("Generated witness Flight endpoint differs from its registered authenticated Worker");
        }
    }

    private static boolean fits(StageResourceGrant offered, GeneratedInputWitnessReadDetail detail) {
        return DatasetReadPageTasks.fitsPage(offered, detail.getObjectReadBytes())
                && offered.getNativeMemoryBytes() >= detail.getObjectReadBytes();
    }

    static SubmitTaskRequest task(QuerySession session, ExecutionAnchor anchor, GeneratedInputWitnessReadDetail detail,
            StageResourceGrant offered, long deadline, Instant now) {
        var grant = offered.toBuilder().setCpuSlots(1).setObjectStoreReadBytes(detail.getObjectReadBytes())
                .setObjectStoreWriteBytes(0).setMediaBytes(0).setShuffleSendBytes(0).setShuffleReceiveBytes(0).build();
        var request = TaskRequestFactory.buildLeafTaskRequest(new TaskRequestFactory.LeafTask(
                new StageExecutionContext.Live(session.withSessionProperties(java.util.Map.of())),
                new TaskRequestFactory.FrozenStagePlan(GeneratedInputWitnessReadContract.plan(detail).toByteArray()),
                new TaskStage(0, TaskPurpose.OUTPUT), 0, grant, List.of(), null, List.of(),
                new StageTaskDeadline(deadline, now), TaskAttemptDescriptor.of(1, 0), List.of(), null,
                List.of()));
        var original = request.taskRequest();
        // The ordinary leaf factory derives fill keys from operator bindings; this exact private direct
        // leaf has none. Bind its independently verified row extent before normal Worker identity and seal.
        var bounded = original.toBuilder().setResourceGrant(original.getResourceGrant().toBuilder()
                .setFillKeys(detail.getRowCount())).setAttempt(original.getAttempt().toBuilder()
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                        .setOwnerIncarnation(anchor.ownerIncarnation())
                        .setFencingToken(anchor.fencingToken()))).build();
        return request.withBoundTask(bounded);
    }

    private static IllegalStateException invalid(String reason) {
        return new IllegalStateException(reason);
    }
}
