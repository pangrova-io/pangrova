package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.coordinator.scheduler.placement.TaskMemoryGrant;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.coordinator.query.execution.dispatch.shuffle.generation.DurableStageShuffleEvidence;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;
import org.pangrova.coordinator.generation.template.PersistedStagePlan;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.execution.stage.QueryExecutionScope;
import org.pangrova.coordinator.query.stage.Stage;
import org.pangrova.coordinator.query.stage.ShuffleInputLayout;
import org.pangrova.coordinator.query.stage.StageDAG;
import org.pangrova.coordinator.query.stage.StageEdge;
import org.pangrova.coordinator.query.stage.StageNode;
import org.pangrova.coordinator.query.execution.split.SplitPlacementWeight;
import org.pangrova.coordinator.scheduler.placement.WorkerPlacementWork;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.exchange.GenerationExchangeFinalization.BatchRange;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PreparedExecution;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PartitionWindow;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PreparedPartition;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.NativeWinner;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.InputRange;
import org.pangrova.persistence.generation.api.exchange.GenerationStageExchangeStore;
import org.pangrova.planner.api.adaptivequery.PartitionGroup;
import org.pangrova.planner.enums.ShuffleType;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.analysis.StageTransfer;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.BatchSerde;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.shuffle.api.ShuffleCommitReceipt.ReadRange;
import org.pangrova.common.api.annotation.Internal;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;

/** Current durable control for the shared DAG and leaf engine; replay never compiles SQL or enumerates a connector. */
@Internal
public final class DurableStageRuntime {
    private final PreparedExecution execution;
    private final Dependencies dependencies;
    private final GenerationJobKey job;
    private final StageExecutionContext.Durable control;
    private final Map<Integer, Integer> physicalCohorts = new ConcurrentHashMap<>();

    /** Runtime dependencies do not become part of the immutable plan or persisted identity. */
    public record Dependencies(GenerationStageExecutionStore stages, WorkerManager workers,
            TaskScheduler scheduler, LongSupplier controlTerm, Duration leaseDuration,
            BiConsumer<PreparedTask, SubmitTaskRequest> beforeSend,
            BiConsumer<PreparedTask, CompletableFuture<DispatchResult>> dispatched,
            GenerationStageExchangeStore exchanges, ExecutionTraceContextFactory traceContexts,
            ToIntFunction<WorkerInfo> localPlacementLoad, DurableSourceReadPreparation sourceReads) {
        public Dependencies {
            java.util.Objects.requireNonNull(traceContexts, "traceContexts");
            java.util.Objects.requireNonNull(localPlacementLoad, "localPlacementLoad");
            java.util.Objects.requireNonNull(sourceReads, "sourceReads");
            java.util.Objects.requireNonNull(stages, "stages");
            java.util.Objects.requireNonNull(workers, "workers");
            java.util.Objects.requireNonNull(scheduler, "scheduler");
            java.util.Objects.requireNonNull(controlTerm, "controlTerm");
            java.util.Objects.requireNonNull(beforeSend, "beforeSend");
            java.util.Objects.requireNonNull(dispatched, "dispatched");
            java.util.Objects.requireNonNull(exchanges, "exchanges");
            if (leaseDuration == null || leaseDuration.isNegative() || leaseDuration.isZero()) {
                throw new IllegalArgumentException("Actual partition lease duration must be positive");
            }
        }
    }

    /** The exact claim, local Worker snapshot and canonical request, returned only after the PG transaction commits. */
    public record PreparedTask(PreparedPartition evidence, WorkerInfo worker, SubmitTaskRequest request)
            implements WindowPartition {
        public GenerationLease lease() {
            return evidence.lease();
        }
    }

    public sealed interface WindowPartition permits PreparedTask, RestoredTask {}

    /** An original Native terminal report, restored without reissuing its attempt. */
    public record RestoredTask(TaskReport report) implements WindowPartition {}

    /** Uses only the current authority returned by the same transactional graph preparation port. */
    public DurableStageRuntime(PreparedExecution execution, Dependencies dependencies) {
        this.execution = java.util.Objects.requireNonNull(execution, "execution");
        this.dependencies = java.util.Objects.requireNonNull(dependencies, "dependencies");
        var spec = execution.authority().dispatchSpec();
        job = new GenerationJobKey(spec.tenantId(), spec.jobId());
        if (!execution.job().tenantId().equals(job.tenantId()) || !execution.job().jobId().equals(job.jobId())
                || spec.stageGraph().purpose() != GenerationGraphPurpose.RELATIONAL_EXPORT) {
            throw new IllegalArgumentException("Durable stage runtime differs from its actual relational job");
        }
        var epochs = new HashMap<Integer, Long>();
        execution.exchanges().forEach(value -> epochs.put(value.registration().producerStageId(),
                value.registration().planEpoch()));
        control = new StageExecutionContext.Durable(execution.authority(), epochs,
                dependencies.traceContexts().capture());
    }

    /** Immutable authority and allocation epochs owning this exact replay, not a synthetic query session. */
    public StageExecutionContext.Durable control() {
        return control;
    }

    /** Hooks real register/finalize RPCs into the existing current-authority metadata barrier. */
    public DurableStageShuffleEvidence shuffleEvidence() {
        return new DurableStageShuffleEvidence(dependencies.exchanges(),
                execution.authority().dispatchSpec(), execution.job().sourceSnapshot(),
                () -> org.pangrova.generation.api.execution.GenerationExecutionOwner.from(
                        execution.authority().executionAnchor()),
                stage -> physicalCohorts.getOrDefault(stage,
                        execution.authority().dispatchSpec().stageGraph().requireStage(stage).parallelism()));
    }

    /** No live SQL, time-travel override, write declaration or discovery intent is admitted during replay. */
    public QueryExecutionScope queryContext() {
        return new QueryExecutionScope(control, Map.of(), null, List.of(), null, List.of(),
                Optional.empty(), Optional.empty());
    }

    /** Installs the committed layout before the stage's outgoing allocation or Worker claims. */
    public ShuffleInputLayout freezeInputRanges(Stage stage, StageDAG dag, Supplier<ShuffleInputLayout> proposal) {
        var frozen = execution.authority().dispatchSpec().stageGraph().requireStage(stage.stageId());
        var output = dag.findDownstreamEdge(stage.stageId());
        if (!frozen.coalescibleHashInputs() || output == null || output.shuffleType() == ShuffleType.BROADCAST) {
            return ShuffleInputLayout.DEFAULT;
        }
        var incoming = dag.incomingEdges(stage.stageId()).stream()
                .sorted(java.util.Comparator.comparing(StageEdge::exchangeId)).toList();
        boolean registered = execution.exchanges().stream().anyMatch(evidence ->
                evidence.registration().exchangeId().equals(output.exchangeId()));
        var ranges = selectInputRanges(!execution.exchanges().isEmpty(), registered,
                candidate -> dependencies.stages().freezeInputRanges(job, execution.authority().executionAnchor(),
                        stage.stageId(), candidate),
                () -> proposal.get().consumers().stream().map(consumer -> new InputRange(
                        consumer.partitions().startInclusive(), consumer.partitions().endExclusive(),
                        durableRange(consumer.ranges().get(incoming.get(0).exchangeId())),
                        incoming.size() == 2 ? durableRange(consumer.ranges().get(incoming.get(1).exchangeId()))
                                : null)).toList());
        if (ranges.isEmpty()) return ShuffleInputLayout.DEFAULT;
        physicalCohorts.put(stage.stageId(), ranges.size());
        var receipts = incoming.stream()
                .map(edge -> dag.findStage(edge.upstreamStageId()).requireShuffleReceipt()).toList();
        var consumers = new ArrayList<ShuffleInputLayout.Consumer>(ranges.size());
        for (var range : ranges) {
            long bytes = 0;
            var selected = new HashMap<String, ReadRange>();
            for (int side = 0; side < receipts.size(); side++) {
                var certificate = side == 0 ? range.first() : range.second();
                if (certificate == null) {
                    var receipt = receipts.get(side);
                    for (int partition = range.startInclusive(); partition < range.endExclusive(); partition++) {
                        bytes += Math.min(Long.MAX_VALUE - bytes, receipt.partitions().get(partition).bytes());
                    }
                } else {
                    bytes += Math.min(Long.MAX_VALUE - bytes, certificate.totalBytes());
                    selected.put(incoming.get(side).exchangeId(), new ReadRange(certificate.startSequence(),
                            certificate.endSequenceExclusive(), certificate.totalBytes(), certificate.totalRows(),
                            certificate.manifestSha256()));
                }
            }
            consumers.add(new ShuffleInputLayout.Consumer(
                    new PartitionGroup(range.startInclusive(), range.endExclusive(), bytes), selected));
        }
        return new ShuffleInputLayout(frozen.parallelism(), consumers);
    }

    static List<InputRange> selectInputRanges(boolean replay, boolean registered,
            Function<List<InputRange>, List<InputRange>> freeze, Supplier<List<InputRange>> proposal) {
        // An original committed layout was elected before any Worker tasks and survives Coordinator loss.
        if (replay) {
            var original = freeze.apply(List.of());
            if (registered || !original.isEmpty()) return original;
        }
        var candidate = proposal.get();
        return freeze.apply(candidate);
    }

    private static BatchRange durableRange(ReadRange range) {
        return range == null ? null : new BatchRange(range.startSequence(), range.endSequenceExclusive(),
                range.bytes(), range.rows(), range.manifestSha256());
    }

    /** Creates ordinary Stage entities from the same persisted graph's exact parallelism and exchange shape. */
    public StageDAG dag() {
        var graph = execution.authority().dispatchSpec().stageGraph();
        validateExchangeContracts(graph);
        List<StageNode> nodes = graph.stages().stream().map(stage -> new StageNode(stage.stageId(),
                new PersistedStagePlan(stage), stage.parallelism(), stage.publicationOutput() ? "OUTPUT" : "COMPUTE",
                List.of())).toList();
        List<StageEdge> edges = graph.exchanges().stream().map(edge -> new StageEdge(edge.upstreamStageId(),
                edge.downstreamStageId(), ShuffleType.valueOf(edge.distribution().name()), edge.distributionKeys(),
                edge.exchangeId(), edge.partitionCount(),
                BatchSerde.valueOf(edge.batchSerde()), edge.requireComplete()))
                .toList();
        Map<Integer, List<Integer>> upstream = new HashMap<>();
        edges.forEach(edge -> upstream.computeIfAbsent(edge.downstreamStageId(), ignored -> new ArrayList<>())
                .add(edge.upstreamStageId()));
        upstream.replaceAll((stage, inputs) -> List.copyOf(inputs));
        return StageDAG.fromNodes(nodes, upstream, edges).withStages(control.executionId());
    }

    /** Opaque persisted bytes are inspected only at this execution boundary, never by the metadata store. */
    static void validateExchangeContracts(GenerationStageGraph graph) {
        if (graph.exchanges().isEmpty()) return;
        Map<Integer, SerializedPlanFragment> plans = new HashMap<>();
        var splittable = new HashMap<Integer, List<String>>();
        graph.stages().forEach(stage -> {
            plans.put(stage.stageId(), new SerializedPlanFragment(stage.planBytes(), List.of(), List.of()));
            if (!stage.splittableHashInputs().isEmpty()) {
                splittable.put(stage.stageId(), stage.splittableHashInputs());
            }
        });
        var transfers = graph.exchanges().stream().map(edge -> new StageTransfer(edge.upstreamStageId(),
                edge.downstreamStageId(), ShuffleType.valueOf(edge.distribution().name()), edge.distributionKeys(),
                edge.exchangeId(), edge.partitionCount(), BatchSerde.valueOf(edge.batchSerde()),
                edge.requireComplete())).toList();
        try {
            AuthorizedStageGraph.validateExchangeContracts(plans, transfers, splittable);
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException(
                    "Persisted exchange wire contract is invalid; rebuild required", failure);
        }
    }

    /** Reads only frozen bytes and exact model contracts; does not resolve a new model version or publication. */
    public DurablePartitionRequest.StageRequestPlan prepareRequestPlan(StageNode node) {
        var graph = execution.authority().dispatchSpec().stageGraph();
        if (!(node.stagePlan() instanceof PersistedStagePlan persisted)
                || !persisted.stage().equals(graph.requireStage(node.stageId()))) {
            throw new IllegalStateException("Runtime stage differs from its immutable graph envelope");
        }
        return new DurablePartitionRequest.StageRequestPlan(persisted.stage(), graph.modelSnapshots());
    }

    @FunctionalInterface
    public interface StageWindows {
        List<WindowPartition> prepare(int firstPartition, int count, Instant now);
    }

    /** Places a batch once and restores original winners on the same authority transaction. */
    public StageWindows bindStageWindows(int stage, DurablePartitionRequest.StageRequestPlan plan,
            IntFunction<DurablePartitionRequest.ExchangeAccess> input) {
        var placement = dependencies.scheduler().bindTenant(job.tenantId());
        return (first, count, now) -> {
            var prepared = dependencies.stages().<WindowPartition>prepareWindow(
                    new PartitionWindow(job, execution.authority().executionAnchor(), stage, first, count,
                            dependencies.controlTerm().getAsLong(), dependencies.leaseDuration(), now),
                    (partition, stored) -> new RestoredTask(winner(stage, partition, stored)),
                    taskPreparation(plan, input, now, placement));
            var tasks = prepared.stream().filter(PreparedTask.class::isInstance).map(PreparedTask.class::cast).toList();
            if (!tasks.isEmpty()) {
                var hydrated = dependencies.sourceReads().revalidate(tasks.get(0).evidence().job(),
                        tasks.stream().map(PreparedTask::request).toList()).iterator();
                // All original window claims committed. Only now consult the retained release policy and
                // choose actual qualified Workers; no remote lookup is performed inside the claim transaction.
                var support = new HashMap<WorkerExecutionIdentity, Double>();
                return prepared.stream().map(partition -> {
                    if (!(partition instanceof PreparedTask task)) return partition;
                    var request = hydrated.next();
                    if (!dependencies.sourceReads().requiresRetainedReader(request)) return task;
                    var worker = reselectQualifiedWorker(task, request, placement, support);
                    return (WindowPartition) new PreparedTask(task.evidence(), worker, request);
                }).toList();
            }
            return prepared;
        };
    }

    private Function<PreparedPartition, WindowPartition> taskPreparation(DurablePartitionRequest.StageRequestPlan plan,
            IntFunction<DurablePartitionRequest.ExchangeAccess> input, Instant now, TaskScheduler placement) {
        long memory = execution.authority().dispatchSpec().maxMemoryBytes();
        var eligible = placement.eligibleWorkersForTenant(memory, dependencies.workers().getActiveWorkers(),
                job.tenantId());
        Map<WorkerExecutionIdentity, Double> windowWork = new HashMap<>();
        return evidence -> {
            var request = DurablePartitionRequest.prepare(evidence, plan,
                    input.apply(evidence.lease().partitionId()), now, control.traceContext());
            var task = request.taskRequest();
            if (TaskMemoryGrant.totalBytes(task.getResourceGrant()) != memory) {
                throw new IllegalStateException("Durable partition resource grant differs from its bound stage");
            }
            long work = placementWork(task);
            var typedOss = dependencies.sourceReads().typedOssWorkerSupport(evidence.job(), task);
            var qualified = eligible.stream().filter(typedOss).filter(worker ->
                    dependencies.sourceReads().artifactOutputWorkerMatches(job.tenantId(), task, worker)).toList();
            var leastLoaded = WorkerPlacementWork.leastLoaded(qualified, task.getOperatorBindingsList(),
                    work, windowWork, dependencies.localPlacementLoad());
            var worker = placement.selectWorker(memory, leastLoaded).orElseThrow(() -> new IllegalStateException(
                    "No actual Worker satisfies the frozen stage capabilities and admitted resource grant"));
            windowWork.merge(worker.workerExecutionIdentity(), (double) work, Double::sum);
            return new PreparedTask(evidence, worker, request);
        };
    }

    private WorkerInfo reselectQualifiedWorker(PreparedTask task, SubmitTaskRequest request,
            TaskScheduler placement, Map<WorkerExecutionIdentity, Double> windowWork) {
        long memory = execution.authority().dispatchSpec().maxMemoryBytes();
        var support = dependencies.sourceReads().workerSupport(task.evidence().job(), request);
        var typedOss = dependencies.sourceReads().typedOssWorkerSupport(task.evidence().job(), request.taskRequest());
        var eligible = placement.eligibleWorkersForTenant(memory, dependencies.workers().getActiveWorkers(),
                job.tenantId()).stream().filter(worker -> support.test(worker.capabilityInventory()))
                .filter(typedOss)
                .filter(worker -> dependencies.sourceReads().artifactOutputWorkerMatches(
                        job.tenantId(), request.taskRequest(), worker)).toList();
        long work = placementWork(request.taskRequest());
        var leastLoaded = WorkerPlacementWork.leastLoaded(eligible, request.taskRequest().getOperatorBindingsList(),
                work, windowWork, dependencies.localPlacementLoad());
        var worker = placement.selectWorker(memory, leastLoaded).orElseThrow(() -> new IllegalStateException(
                "No original qualified Native Worker satisfies the committed retained export grant"));
        windowWork.merge(worker.workerExecutionIdentity(), (double) work, Double::sum);
        return worker;
    }

    private static long placementWork(TaskRequest task) {
        long work = 0;
        for (var split : task.getSplitsList()) {
            work += Math.min(Long.MAX_VALUE - work, SplitPlacementWeight.forBoundSplit(split));
        }
        for (var input : task.getExchangeInputsList()) {
            for (var partition : input.getExternal().getPublicationsList()) {
                work += Math.min(Long.MAX_VALUE - work, Math.max(0L, partition.getTotalBytes()));
            }
        }
        return Math.max(1L, work);
    }

    /** Registers the exact bound attempt after issuance and before the Worker receives it. */
    public void registerBeforeSend(PreparedTask task, SubmitTaskRequest bound) {
        dependencies.beforeSend().accept(task, bound);
    }

    /** Attaches the HTTP acknowledgement to the registered attempt. */
    public void dispatched(PreparedTask task, CompletableFuture<DispatchResult> acknowledgement) {
        dependencies.dispatched().accept(task, acknowledgement);
    }

    private TaskReport winner(int stage, int partition, NativeWinner stored) {
        try {
            var report = TaskReport.parseFrom(stored.originalWireBytes());
            var attempt = report.getAttempt();
            boolean identity = attempt.getQueryOrJobId().equals(job.executionId())
                    && attempt.getStageId() == stage && attempt.getPartitionId() == partition
                    && exactIssuedAttempt(stored, attempt);
            if (!identity || attempt.getTaskId().isBlank()) {
                throw new IllegalStateException(
                        "Persisted Native winner differs from the actual issued attempt; rebuild required");
            }
            requireNativeCompletion(report);
            execution.exchanges().stream().map(value -> value.registration())
                    .filter(value -> value.producerStageId() == stage).forEach(value -> {
                        if (attempt.getPlanEpoch() != value.planEpoch()) {
                            throw new IllegalStateException(
                                    "Stored producer winner changed its original allocation epoch");
                        }
                    });
            return report;
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalStateException(
                    "Persisted Native winner is not the canonical whole report; rebuild required", malformed);
        }
    }

    private static void requireNativeCompletion(TaskReport report) {
        var coverage = report.getCoverage();
        if (report.getState() != TaskState.TASK_STATE_FINISHED || report.hasError()
                || report.getReportOrigin() != org.pangrova.protocol.v2.TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE
                || !completeCoverage(coverage)) {
            throw new IllegalStateException(
                    "Persisted winner is not complete original Native evidence; rebuild required");
        }
    }

    private static boolean completeCoverage(org.pangrova.protocol.v2.CoverageReport coverage) {
        return coverage.getCompletionState() == org.pangrova.protocol.v2.CompletionState.COMPLETION_STATE_COMPLETE
                && coverage.getExpectedWorkUnits() >= 0
                && coverage.getExpectedWorkUnits() == coverage.getCompletedWorkUnits()
                && coverage.getFailedWorkUnitIdsCount() == 0 && !coverage.getAllWorkUnitsFailed()
                && coverage.getCoverageRatio() == 1.0;
    }

    private static boolean exactIssuedAttempt(GenerationStageExecutionStore.NativeWinner stored,
            org.pangrova.protocol.v2.TaskAttemptId attempt) {
        var owner = attempt.getExecutionOwner();
        return attempt.getAttemptId() == stored.attemptId() && attempt.getFencingToken() == stored.fencingToken()
                && attempt.getControlEpoch() == stored.controlTerm()
                && owner.getOwnerId().equals(stored.executionOwner().ownerId())
                && owner.getOwnerIncarnation().equals(stored.executionOwner().ownerIncarnation())
                && owner.getFencingToken() == stored.executionOwner().fencingToken();
    }
}
