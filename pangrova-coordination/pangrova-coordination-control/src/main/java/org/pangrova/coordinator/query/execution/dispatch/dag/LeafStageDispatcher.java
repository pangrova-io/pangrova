package org.pangrova.coordinator.query.execution.dispatch.dag;

import org.pangrova.coordinator.query.execution.dispatch.shuffle.ExchangeSourceBuilder;
import org.pangrova.planner.enums.StagePlanMode;
import org.pangrova.shuffle.api.coordinator.ExternalShuffleDescriptorEncoder;

import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.execution.context.TaskDispatchAuthority;
import org.pangrova.execution.context.TaskRequestFactory;
import org.pangrova.execution.api.stage.TaskStage;
import org.pangrova.execution.api.enums.TaskPurpose;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.execution.task.StageDispatchRecord;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.QualifiedIndexReadTarget;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ScalarReadTarget;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.OfficialReadTarget;
import org.pangrova.protocol.catalog.NativeOfficialIndexReadCodec;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.ResultColumnLogicalType;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableStageRuntime;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.OriginalResultIssuanceGate;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.RetainedQueryRecoveryPlanner;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurablePartitionRequest;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.StagePartitionDispatcher;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.generation.execution.binding.GenerationPartitionResources;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.StageSplitPartitions;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.DispatchCanceller;
import org.pangrova.coordinator.query.stage.Stage;
import org.pangrova.coordinator.query.stage.ShuffleInputLayout.Consumer;
import org.pangrova.coordinator.query.stage.StageDAG;
import org.pangrova.coordinator.query.stage.StageEdge;
import org.pangrova.coordinator.query.stage.StageNode;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.catalog.PaimonAcceptedSnapshotReadContract;
import org.pangrova.protocol.source.IcebergEqualityReadContract;
import org.pangrova.protocol.catalog.PaimonOssLogicalReadContract;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Dispatches leaf-stage tasks to workers, partitions splits across tasks,
 * and collects dispatch results.
 */
final class LeafStageDispatcher {

    private static final Logger LOG = LoggerFactory.getLogger(LeafStageDispatcher.class);
    private static final long MAX_DML_MEMORY_BYTES = 256L * 1024 * 1024;

    private final org.pangrova.coordinator.scheduler.TaskDispatcher dispatcher;
    private final long taskTimeoutSeconds;
    private final TaskStageRegistrar taskStageRegistrar;
    private final PublishedGenerationBindingResolver artifactBindingResolver;
    private final ExternalShuffleDescriptorEncoder descriptorEncoder;
    private final boolean remoteShuffle;
    private final boolean localShuffle;
    private final StagePartitionDispatcher partitions;
    private final NativeReadReceiptPorts retainedReadPlacement;

    LeafStageDispatcher(org.pangrova.coordinator.scheduler.TaskDispatcher dispatcher,
                        QueryStateJournal stateJournal,
                        long taskTimeoutSeconds,
                        DispatchCanceller canceller,
                        TaskStageRegistrar taskStageRegistrar,
                        LeafDispatchOptions options) {
        this.dispatcher = dispatcher;
        this.taskTimeoutSeconds = taskTimeoutSeconds;
        this.taskStageRegistrar = taskStageRegistrar;
        this.artifactBindingResolver = options.artifactBindingResolver();
        this.descriptorEncoder = options.descriptorEncoder();
        this.remoteShuffle = options.remoteShuffle();
        this.localShuffle = options.localShuffle();
        this.retainedReadPlacement = options.retainedReadPlacement();
        this.partitions = new StagePartitionDispatcher(dispatcher, canceller, options.taskAccessBinder(),
                stateJournal == null ? null : stateJournal::appendTaskIssuancesSync);
    }

    record LeafDispatchOptions(
            PublishedGenerationBindingResolver artifactBindingResolver,
            boolean localShuffle,
            ExternalShuffleDescriptorEncoder descriptorEncoder,
            boolean remoteShuffle,
            UnaryOperator<SubmitTaskRequest> taskAccessBinder,
            NativeReadReceiptPorts retainedReadPlacement) {
        LeafDispatchOptions(PublishedGenerationBindingResolver artifactBindingResolver, boolean localShuffle,
                ExternalShuffleDescriptorEncoder descriptorEncoder, boolean remoteShuffle,
                UnaryOperator<SubmitTaskRequest> taskAccessBinder) {
            this(artifactBindingResolver, localShuffle, descriptorEncoder, remoteShuffle, taskAccessBinder,
                    new NativeReadReceiptPorts());
        }
    }

    record LeafDispatch(
            StageExecutionContext execution,
            StageNode plan,
            BoundExecutionPlan boundPlan,
            List<QuerySplit> splitsWithPaths,
            WorkerSelector workerSelector,
            StageDAG dag,
            List<StageDispatchRecord> dispatched,
            org.pangrova.protocol.rest.config.WriteConfig writeConfig,
            boolean distributedRetrieval,
            long planEpoch, DurableStageRuntime durable, List<Integer> buildKeyOrdinals,
            Optional<SynchronousInsertStage> synchronousInsert,
            Optional<? extends QualifiedIndexReadTarget> indexReadWorker) {
        org.pangrova.query.api.session.QuerySession session() {
            return execution.requireLiveSession();
        }
    }

    private record SourceObjectSplits(List<QuerySplit> splits, long weight) {}

    private record PreparedDispatch(
            TaskRequestFactory.FrozenStagePlan stagePlan,
            ExchangeSourceBuilder.StageInputs exchangeInputs,
            WorkerSelector placement,
            org.pangrova.protocol.rest.config.ShuffleConfig shuffleConfig,
            List<List<DataSplit>> partitionedSplits,
            List<List<String>> partitionFilePaths,
            List<Long> partitionWork,
            Optional<java.util.function.Predicate<WorkerInfo>> writePlacement,
            boolean hasArtifacts,
            int taskCount,List<TaskRequestFactory.FrozenStagePlan> literalPlans) {}

    java.util.function.Supplier<List<DAGDispatchEngine.PartitionDispatch>> prepareLeafDispatch(
            LeafDispatch input, DurablePartitionRequest.StageRequestPlan durablePlan, boolean allowCapacityDeferral) {
        var temporal = org.pangrova.protocol.substrait.TemporalResourceAdmission.sections(
                parseTemporalPlan(input.boundPlan().planBytes()));
        if (!temporal.isEmpty()) {
            var edge = input.dag().findDownstreamEdge(input.plan().stageId());
            org.pangrova.protocol.substrait.TemporalResourceAdmission.requirePublication(
                    remoteShuffle, localShuffle, edge != null && edge.requireComplete());
        }
        if (input.planEpoch() <= 0) {
            throw new IllegalArgumentException("planEpoch must be positive");
        }
        if (input.durable() != null) {
            return () -> {
                try {
                    return dispatchDurable(input, durablePlan);
                } catch (org.pangrova.coordinator.exception.CohortCapacityPendingException pending) {
                    throw cannotDefer(pending);
                }
            };
        }
        PreparedDispatch prepared = prepareDispatch(input);
        return () -> dispatchPrepared(input, prepared, allowCapacityDeferral);
    }

    private static io.substrait.proto.Plan parseTemporalPlan(byte[] bytes) {
        try {
            return org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(bytes);
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed canonical stage plan", malformed);
        }
    }

    private List<DAGDispatchEngine.PartitionDispatch> dispatchPrepared(
            LeafDispatch input, PreparedDispatch prepared, boolean allowCapacityDeferral) {
        List<DAGDispatchEngine.PartitionDispatch> dispatches = new ArrayList<>();
        var templates = input.boundPlan().operatorBindings();
        if (prepared.hasArtifacts()) {
            if (artifactBindingResolver == null) {
                throw new IllegalStateException("artifact retrieval plan has no durable metadata resolver");
            }
            artifactBindingResolver.retainSnapshotPinsForExecution(
                    input.session().tenantId(), input.execution().executionId(), templates,
                    input.execution() instanceof StageExecutionContext.Live l ? l.queryAnchor().map(a->new PublishedGenerationBindingResolver.LiveRead(a,l.principal())):Optional.empty());
        }
        for (int first = 0; first < prepared.taskCount();) {
            int last = first + Math.min(QueryStateJournal.MAX_TASK_ISSUANCE_BATCH, prepared.taskCount() - first);
            var taskBindings = prepared.hasArtifacts()
                    ? materializeArtifactBindings(input.execution(), templates,
                            prepared.partitionedSplits().subList(first, last))
                    : java.util.Collections.nCopies(last - first, templates);
            dispatchPreparedWindow(input, prepared, dispatches, first, last, taskBindings, allowCapacityDeferral);
            first = last;
        }
        LOG.info("event=push_mode_dispatch queryId={} stageId={} splits={}"
                        + " tasks={} shufflePartitions={}",
                input.session().queryId(), input.plan().stageId(),
                input.splitsWithPaths().size(), prepared.taskCount(),
                prepared.shuffleConfig() == null
                        ? 0 : prepared.shuffleConfig().numPartitions());
        return dispatches;
    }

    private void dispatchPreparedWindow(LeafDispatch input, PreparedDispatch prepared,
            List<DAGDispatchEngine.PartitionDispatch> dispatches, int first, int last,
            List<List<OperatorBinding>> taskBindings, boolean allowCapacityDeferral) {
        // Only a complete stage cohort has exact target counts before any task is issued.
        // A later issuance window may overlap earlier windows, so do not treat its partial
        // target count as the whole stage's resource budget.
        boolean complete = first == 0 && last == prepared.taskCount();
        List<StagePartitionDispatcher.Candidate> candidates;
        try {
            candidates = complete ? completeCohort(input, prepared, taskBindings)
                    : partialCohort(input, prepared, first, last, taskBindings);
        } catch (org.pangrova.coordinator.exception.CohortCapacityPendingException pending) {
            // Only the original, pure ordinary read cohort is eligible to be retried before
            // issuance. Artifact custody and partial/durable/WRITE cohorts use existing failure.
            if (complete && !prepared.hasArtifacts() && allowCapacityDeferral
                    && pending.canDeferWholeCohort(prepared.taskCount(), input.session().queryId())) {
                throw pending;
            }
            throw cannotDefer(pending);
        }
        List<StagePartitionDispatcher.Issued> issued;
        try {
            if (input.writeConfig() != null && input.execution() instanceof StageExecutionContext.Live live
                    && live.sdkWrite().isPresent()) {
                var sdk = live.sdkWrite().orElseThrow();
                issued = partitions.dispatchSdkWriteCohort(candidates, request -> sdk.allocate(request.taskRequest()));
            } else {
                issued = partitions.dispatchCohort(candidates);
            }
        } catch (org.pangrova.coordinator.exception.CohortCapacityPendingException pending) {
            // A failure after entering the issuance boundary has uncertain side effects; never reissue it.
            throw cannotDefer(pending);
        }
        for (int index = 0; index < issued.size(); index++) {
            dispatches.add(dispatchRecord(issued.get(index), candidates.get(index).worker()));
        }
    }

    private static org.pangrova.scheduler.api.exception.NoAvailableWorkerException cannotDefer(
            org.pangrova.coordinator.exception.CohortCapacityPendingException pending) {
        var failure = new org.pangrova.scheduler.api.exception.NoAvailableWorkerException(
                "Complete cohort cannot be safely deferred with current capacity");
        failure.addSuppressed(pending);
        return failure;
    }

    private List<StagePartitionDispatcher.Candidate> partialCohort(LeafDispatch input, PreparedDispatch prepared,
            int first, int last, List<List<OperatorBinding>> taskBindings) {
        List<StagePartitionDispatcher.Candidate> candidates = new ArrayList<>(last - first);
        Map<WorkerExecutionIdentity, Double> windowWork = new HashMap<>();
        for (int partition = first; partition < last; partition++) {
            long work = prepared.partitionWork().get(partition);
            var worker = selectWorker(input, prepared, partition, work, windowWork);
            var limit = prepared.placement().computeResourceLimit(stageParallelism(input), 1, worker);
            var request = buildTaskRequest(input, prepared, partition, worker, taskBindings.get(partition - first),
                    limit);
            candidates.add(new StagePartitionDispatcher.Candidate(request, worker));
            if (work > 0) {
                windowWork.merge(worker.workerExecutionIdentity(), (double) work, Double::sum);
            }
        }
        return candidates;
    }

    private List<StagePartitionDispatcher.Candidate> completeCohort(LeafDispatch input, PreparedDispatch prepared,
            List<List<OperatorBinding>> taskBindings) {
        var bindings = input.boundPlan().operatorBindings();
        return placeCompleteCohort(prepared.placement(), prepared.taskCount(), stageParallelism(input),
                prepared.partitionWork()::get, (partition, work, windowWork, assigned) ->
                        selectCohortWorker(input, prepared, partition, work, bindings, windowWork, assigned),
                (partition, worker, limit) ->
                        buildTaskRequest(input, prepared, partition, worker, taskBindings.get(partition), limit));
    }

    List<DAGDispatchEngine.PartitionDispatch> dispatchRecoveredOutput(
            OriginalResultIssuanceGate gate, WorkerSelector selector,
            java.util.function.Predicate<WorkerInfo> qualification, Runnable onCommitted) {
        if (!remoteShuffle || localShuffle || gate.partitionCount() > QueryStateJournal.MAX_TASK_ISSUANCE_BATCH) {
            throw new IllegalStateException("Recovered original result requires one exact external Shuffle cohort");
        }
        var candidates = prepareRecoveredOutput(gate, selector, qualification, taskTimeoutSeconds,
                java.time.Instant.now());
        var issued = partitions.dispatchRecoveredResult(candidates, gate, onCommitted);
        var results = new ArrayList<DAGDispatchEngine.PartitionDispatch>(issued.size());
        for (int i = 0; i < issued.size(); i++) {
            results.add(dispatchRecord(issued.get(i), candidates.get(i).worker()));
        }
        return List.copyOf(results);
    }

    List<DAGDispatchEngine.PartitionDispatch> dispatchRecoveredCompute(
            RetainedQueryRecoveryPlanner.PreparedAdaptive prepared,
            RetainedQueryRecoveryPlanner.RegisteredAdaptiveCompute registered, WorkerSelector selector,
            java.util.function.Predicate<WorkerInfo> qualification, Runnable onCommitted) {
        if (!remoteShuffle || localShuffle) {
            throw new IllegalStateException("Recovered original compute requires governed external Shuffle");
        }
        var placement = selector.bindStagePlacement(prepared.tenant());
        var now = java.time.Instant.now();
        var deadline = org.pangrova.execution.api.deadline.StageTaskDeadline.after(
                java.time.Duration.ofSeconds(taskTimeoutSeconds), now);
        int taskCount = prepared.registration().expectedProducerCount();
        var candidates = placeCompleteCohort(placement, taskCount, taskCount, prepared::partitionWork,
                (partition, work, windowWork, assigned) -> placement.selectMatchingCohortWorker(
                        prepared.tenant(), List.of(), List.of(), work, windowWork, assigned,
                        qualification.and(LeafStageDispatcher::remoteTransport)),
                (partition, worker, grant) -> prepared.request(
                        partition, grant, deadline, now, registered.allocation(), registered.handle()));
        var issued = partitions.dispatchRecoveredAdaptiveCompute(candidates, registered.issuance(), onCommitted);
        var results = new ArrayList<DAGDispatchEngine.PartitionDispatch>(issued.size());
        for (int i = 0; i < issued.size(); i++) {
            results.add(dispatchRecord(issued.get(i), candidates.get(i).worker()));
        }
        return List.copyOf(results);
    }

    static List<StagePartitionDispatcher.Candidate> prepareRecoveredOutput(
            OriginalResultIssuanceGate gate, WorkerSelector selector,
            java.util.function.Predicate<WorkerInfo> qualification, long timeoutSeconds, java.time.Instant now) {
        var placement = selector.bindStagePlacement(gate.tenantId());
        var deadline = org.pangrova.execution.api.deadline.StageTaskDeadline.after(
                java.time.Duration.ofSeconds(timeoutSeconds), now);
        int partitions = gate.partitionCount();
        return placeCompleteCohort(placement, partitions, partitions, gate::partitionWork,
                (partition, work, windowWork, assigned) -> placement.selectMatchingCohortWorker(
                        gate.tenantId(), List.of(), List.of(), work, windowWork, assigned,
                        qualification.and(LeafStageDispatcher::remoteTransport)),
                (partition, worker, grant) -> gate.preparePartition(partition, grant, deadline, now));
    }

    @FunctionalInterface
    private interface CompleteCohortPlacement {
        WorkerInfo select(int partition, long work,
                Map<WorkerExecutionIdentity, Double> windowWork, Map<WorkerExecutionIdentity, Integer> assigned);
    }

    @FunctionalInterface
    private interface CompleteCohortRequest {
        SubmitTaskRequest prepare(int partition, WorkerInfo worker, StageResourceGrant grant);
    }

    private static List<StagePartitionDispatcher.Candidate> placeCompleteCohort(
            WorkerSelector placement, int taskCount, int parallelism, java.util.function.IntToLongFunction workByTask,
            CompleteCohortPlacement selection, CompleteCohortRequest requests) {
        List<WorkerInfo> selected = new ArrayList<>(taskCount);
        Map<WorkerExecutionIdentity, Integer> assigned = new HashMap<>();
        Map<WorkerExecutionIdentity, Double> windowWork = new HashMap<>();
        for (int partition = 0; partition < taskCount; partition++) {
            long work = workByTask.applyAsLong(partition);
            var worker = selection.select(partition, work, windowWork, assigned);
            selected.add(worker);
            assigned.merge(worker.workerExecutionIdentity(), 1, Integer::sum);
            if (work > 0) {
                windowWork.merge(worker.workerExecutionIdentity(), (double) work, Double::sum);
            }
        }

        // Revalidate each exact incarnation once and use one common grant for all its
        // tasks; a heartbeat received between partitions cannot split one budget into
        // inconsistent per-task resource limits. This is a sizing snapshot, not an
        // atomic multi-stage admission reservation: another dispatch or Worker
        // allocation can still change capacity before prepare and transport.
        Map<WorkerExecutionIdentity, StageResourceGrant> grants = new HashMap<>();
        List<StagePartitionDispatcher.Candidate> candidates = new ArrayList<>(selected.size());
        for (int partition = 0; partition < selected.size(); partition++) {
            var worker = selected.get(partition);
            var identity = worker.workerExecutionIdentity();
            var limit = grants.computeIfAbsent(identity, ignored -> placement
                    .computeCohortResourceLimit(parallelism, 1, worker, assigned.get(identity)));
            var request = requests.prepare(partition, worker, limit);
            candidates.add(new StagePartitionDispatcher.Candidate(request, worker));
        }
        return List.copyOf(candidates);
    }

    private PreparedDispatch prepareDispatch(LeafDispatch input) {
        var plan = input.plan();
        var shuffleConfig = buildShuffleConfig(plan, input.dag(), remoteShuffle, localShuffle);
        var splits = input.splitsWithPaths();
        boolean leafStage = !splits.isEmpty();
        boolean hasArtifactBindings = input.boundPlan().operatorBindings().stream()
                .anyMatch(binding -> binding.getArtifactsCount() > 0);
        var artifactGroups = hasArtifactBindings ? groupSourceObjects(splits) : List.<SourceObjectSplits>of();
        int ordinaryCount = taskCount(input, shuffleConfig, leafStage, hasArtifactBindings, artifactGroups.size());
        List<TaskRequestFactory.FrozenStagePlan> literalPlans=List.of();
        if(ordinaryCount==1 && plan.stageId()==0 && shuffleConfig==null && splits.isEmpty() && input.writeConfig()!=null
                && !hasArtifactBindings && input.boundPlan().operatorBindings().isEmpty() && !input.distributedRetrieval()
                && input.synchronousInsert().isEmpty() && input.indexReadWorker().isEmpty()
                && input.dag().findDownstreamEdge(plan.stageId())==null
                && input.execution() instanceof StageExecutionContext.Live live && live.sdkWrite().isPresent()) {
            literalPlans=live.sdkWrite().orElseThrow().closedLiteralPartitions(
                    com.google.protobuf.ByteString.copyFrom(input.boundPlan().planBytes()),input.workerSelector().activeWorkerCount())
                    .stream().map(wire -> new TaskRequestFactory.FrozenStagePlan(wire.toByteArray())).toList();
        }
        int taskCount = literalPlans.isEmpty() ? ordinaryCount : literalPlans.size();
        if (input.writeConfig() != null && input.execution() instanceof StageExecutionContext.Live live) {
            live.sdkWrite().ifPresent(sdk -> sdk.requireWriterCohort(taskCount));
        }
        if (input.synchronousInsert().isPresent() && taskCount != 1) {
            throw new IllegalStateException("Synchronous generated INSERT requires one qualified original writer");
        }
        if (frozenStageWriter(input).isPresent()
                && (taskCount != 1 || input.writeConfig() == null || shuffleConfig != null
                        || input.indexReadWorker().isPresent() || input.synchronousInsert().isPresent())) {
            throw new IllegalStateException("Frozen FILE requires one original Native INSERT writer");
        }
        requireOriginalIndexPlacement(input, taskCount, shuffleConfig);
        var assigned = hasArtifactBindings
                ? partitionArtifactSplits(artifactGroups, taskCount)
                : StageSplitPartitions.partitionSplits(splits, taskCount,
                        QuerySplit::estimatedPlacementWeight);
        var partitionedSplits = assigned.stream()
                .map(partition -> partition.stream().map(QuerySplit::data).toList()).toList();
        var partitionFilePaths = assigned.stream()
                .map(partition -> partition.stream().flatMap(split -> split.filePaths().stream()).toList())
                .toList();
        var stage = input.dag().findStage(plan.stageId());
        var consumers = stage == null ? List.<Consumer>of() : stage.shuffleInputs().consumers();
        var work = consumers.isEmpty() ? assigned.stream().map(LeafStageDispatcher::placementWork).toList()
                : consumers.stream().map(consumer -> consumer.partitions().totalBytes()).toList();
        return new PreparedDispatch(new TaskRequestFactory.FrozenStagePlan(input.boundPlan().planBytes()),
                ExchangeSourceBuilder.prepare(plan, input.dag(), input.dispatched()),
                input.workerSelector().bindStagePlacement(input.session().tenantId()),
                shuffleConfig, partitionedSplits, partitionFilePaths, work, originalOssReplacement(input),
                hasArtifactBindings, taskCount,literalPlans);
    }

    private static void requireOriginalIndexPlacement(LeafDispatch input, int taskCount,
            org.pangrova.protocol.rest.config.ShuffleConfig shuffleConfig) {
        var splits = input.splitsWithPaths();
        var plan = input.plan();
        boolean scalarRead = splits.stream().anyMatch(split -> split.data().hasFileDetail()
                && split.data().getFileDetail().hasLanceScalarIndex());
        boolean officialRead = splits.stream().anyMatch(split -> split.data().hasFileDetail()
                && split.data().getFileDetail().hasLanceOfficialIndex());
        boolean indexedRead = scalarRead || officialRead;
        var target = input.indexReadWorker();
        if ((scalarRead && officialRead) || indexedRead != target.isPresent()
                || (scalarRead && !(target.orElseThrow() instanceof ScalarReadTarget))
                || (officialRead && !(target.orElseThrow() instanceof OfficialReadTarget))
                || (indexedRead && (splits.size() != 1 || taskCount != 1 || shuffleConfig != null
                        || input.writeConfig() != null || input.distributedRetrieval()
                        || input.synchronousInsert().isPresent() || !plan.exchangeSources().isEmpty()
                        || !input.boundPlan().operatorBindings().isEmpty() || !input.buildKeyOrdinals().isEmpty()))) {
            throw new IllegalStateException("Private indexed read lost its one exact original Worker/task");
        }
    }

    private int taskCount(
            LeafDispatch input,
            org.pangrova.protocol.rest.config.ShuffleConfig shuffleConfig,
            boolean leafStage,
            boolean hasArtifactBindings,
            int artifactSourceCount) {
        int workerCount = input.workerSelector().activeWorkerCount();
        if (workerCount <= 0) {
            throw new org.pangrova.scheduler.api.exception.NoAvailableWorkerException(
                    "No available worker for task dispatch: no schedulable capacity for this stage");
        }
        int rawParallelism = rawParallelism(input, leafStage, workerCount);
        int clusterCap = workerCount > Integer.MAX_VALUE / WorkerSelector.MAX_TASKS_PER_WORKER
                ? Integer.MAX_VALUE : workerCount * WorkerSelector.MAX_TASKS_PER_WORKER;
        var stage = input.dag().findStage(input.plan().stageId());
        int taskCount = stage != null && !stage.shuffleInputs().consumers().isEmpty()
                ? stage.physicalTaskCount()
                : taskCountForGraph(input.plan(), input.dag(), remoteShuffle, rawParallelism, clusterCap);
        if (hasArtifactBindings) taskCount = artifactTaskCount(input, artifactSourceCount, taskCount);
        boolean outputStage = input.dag().findDownstreamEdge(
                input.plan().stageId()) == null;
        if (outputStage && shuffleConfig == null && !input.distributedRetrieval()
                && input.plan().stagePlan().mode() == StagePlanMode.LIVE_QUERY) {
            taskCount = 1;
        }
        return taskCount;
    }

    private int artifactTaskCount(LeafDispatch input, int artifactSourceCount, int taskCount) {
        int count = Math.min(taskCount, Math.max(1, artifactSourceCount));
        if (count != taskCount && requiresExactPartitionCount(input.plan(), input.dag(), remoteShuffle)) {
            throw new IllegalStateException("Artifact-bound task count cannot change an allocated exchange cohort");
        }
        return count;
    }

    /** Exchange identities enumerate every consumer and registered producer partition, irrespective of capacity. */
    static int taskCountForGraph(StageNode plan, StageDAG dag, boolean remoteShuffle,
            int rawParallelism, int clusterCap) {
        return requiresExactPartitionCount(plan, dag, remoteShuffle)
                ? plan.parallelism() : Math.min(rawParallelism, clusterCap);
    }

    private static boolean requiresExactPartitionCount(StageNode plan, StageDAG dag, boolean remoteShuffle) {
        return plan.stagePlan().mode() == org.pangrova.planner.enums.StagePlanMode.DURABLE_REPLAY
                || !dag.edges().getOrDefault(plan.stageId(), List.of()).isEmpty()
                || remoteShuffle && dag.findDownstreamEdge(plan.stageId()) != null;
    }

    private static int rawParallelism(
            LeafDispatch input, boolean leafStage, int workerCount) {
        if (!leafStage) {
            return input.plan().parallelism();
        }
        if (input.distributedRetrieval()) {
            return Math.min(input.splitsWithPaths().size(), Math.max(workerCount, 1));
        }
        return Math.min(input.plan().parallelism(),
                Math.max(input.splitsWithPaths().size(), 1));
    }

    private static DAGDispatchEngine.PartitionDispatch dispatchRecord(StagePartitionDispatcher.Issued issued,
            WorkerInfo worker) {
        return new DAGDispatchEngine.PartitionDispatch(issued.acknowledgement(), worker.httpPort(),
                worker.transportPort(), worker.workerId(), issued.request(), null);
    }

    private List<DAGDispatchEngine.PartitionDispatch> dispatchDurable(
            LeafDispatch input, DurablePartitionRequest.StageRequestPlan requestPlan) {
        List<DAGDispatchEngine.PartitionDispatch> result = new ArrayList<>();
        int stage = input.plan().stageId();
        int total = input.dag().findStage(stage).physicalTaskCount();
        int window = Math.min(GenerationStageExecutionStore.PARTITION_WINDOW,
                QueryStateJournal.MAX_TASK_ISSUANCE_BATCH);
        var exchangeInputs = ExchangeSourceBuilder.prepare(input.plan(), input.dag(), input.dispatched());
        var shuffleOutput = buildShuffleConfig(input.plan(), input.dag(), true);
        var allocation = shuffleHandle(input.dag(), stage);
        var windows = input.durable().bindStageWindows(stage, requestPlan,
                partition -> new DurablePartitionRequest.ExchangeAccess(input.planEpoch(),
                        exchangeInputs.bind(partition, null), shuffleOutput, allocation, descriptorEncoder));
        for (int first = 0; first < total; first += Math.min(window, total - first)) {
            int count = Math.min(window, total - first);
            var prepared = windows.prepare(first, count, java.time.Instant.now());
            if (prepared.size() != count) {
                throw new IllegalStateException(
                        "Exact durable partition window is not claimable by the current execution owner");
            }
            Map<String, DurableStageRuntime.PreparedTask> tasks = new HashMap<>();
            var candidates = prepared.stream().filter(DurableStageRuntime.PreparedTask.class::isInstance)
                    .map(DurableStageRuntime.PreparedTask.class::cast)
                    .map(task -> {
                        tasks.put(task.request().taskRequest().getAttempt().getTaskId(), task);
                        return new StagePartitionDispatcher.Candidate(task.request(), task.worker());
                    }).toList();
            var issued = partitions.dispatchCohort(candidates, bound -> input.durable().registerBeforeSend(
                    tasks.get(bound.taskRequest().getAttempt().getTaskId()), bound)).iterator();
            for (var partition : prepared) {
                if (partition instanceof DurableStageRuntime.PreparedTask task) {
                    var dispatch = issued.next();
                    input.durable().dispatched(task, dispatch.acknowledgement());
                    result.add(dispatchRecord(dispatch, task.worker()));
                } else {
                    var report = ((DurableStageRuntime.RestoredTask) partition).report();
                    result.add(new DAGDispatchEngine.PartitionDispatch(
                            java.util.concurrent.CompletableFuture.completedFuture(null), 0, 0, null, null, report));
                }
            }
        }
        return List.copyOf(result);
    }

    private WorkerInfo selectCohortWorker(LeafDispatch input, PreparedDispatch prepared, int partition, long work,
            List<OperatorBinding> bindings, Map<WorkerExecutionIdentity, Double> windowWork,
            Map<WorkerExecutionIdentity, Integer> assigned) {
        var nativeIndex = nativeIndexPlacement(input, bindings);
        if (nativeIndex.isPresent()) {
            return prepared.placement().selectMatchingCohortWorker(input.session().tenantId(),
                    prepared.partitionFilePaths().get(partition), bindings, work, windowWork, assigned,
                    withReadTransport(prepared, nativeIndex).orElseThrow());
        }
        var replacement = prepared.writePlacement();
        if (replacement.isPresent()) {
            return prepared.placement().selectMatching(input.session().tenantId(), replacement.orElseThrow());
        }
        var stageWriter = frozenStageWriter(input);
        if (stageWriter.isPresent()) return selectFrozenStageWriter(input, prepared, stageWriter.orElseThrow());
        var retained = readPlacement(input, prepared, partition);
        if (retained.isPresent()) {
            return prepared.placement().selectMatchingCohortWorker(input.session().tenantId(),
                    prepared.partitionFilePaths().get(partition), bindings, work, windowWork, assigned,
                    retained.orElseThrow());
        }
        if (input.indexReadWorker().isPresent()) return selectIndexReadWorker(input, prepared);
        if (input.synchronousInsert().isPresent()) {
            return prepared.placement().selectMatching(input.session().tenantId(),
                    input.synchronousInsert().orElseThrow()::supportsWorker);
        }
        return prepared.placement().selectCohortWorker(input.session().tenantId(),
                work > 0 ? prepared.partitionFilePaths().get(partition) : List.of(),
                bindings, work, windowWork, assigned);
    }

    private Optional<Predicate<WorkerInfo>> readPlacement(LeafDispatch input, PreparedDispatch prepared,
            int partition) {
        var retained = retainedFormatPlacement(input, prepared, partition);
        if (input.writeConfig() != null || input.indexReadWorker().isPresent()
                || input.synchronousInsert().isPresent()) return retained;
        return withReadTransport(prepared, retained);
    }

    private Optional<Predicate<WorkerInfo>> withReadTransport(PreparedDispatch prepared,
            Optional<Predicate<WorkerInfo>> role) {
        return requireReadTransport(role, remoteShuffle && prepared.shuffleConfig() != null,
                prepared.exchangeInputs().hasExternal());
    }

    // A REMOTE deployment also runs ordinary tasks. Only actual external inputs and outputs
    // require a private listener, before an individual or complete cohort is durably issued.
    static Optional<Predicate<WorkerInfo>> requireReadTransport(Optional<Predicate<WorkerInfo>> role,
            boolean producer, boolean consumer) {
        if (!producer && !consumer) return role;
        Predicate<WorkerInfo> transport = LeafStageDispatcher::remoteTransport;
        return Optional.of(role.map(transport::and).orElse(transport));
    }

    private static boolean remoteTransport(WorkerInfo worker) {
        var installed = worker.shuffleDeployment();
        return worker.copyTaskTlsPort() > 0 && installed != null && "REMOTE".equals(installed.mode());
    }

    private Optional<java.util.function.Predicate<WorkerInfo>> retainedFormatPlacement(
            LeafDispatch input, PreparedDispatch prepared, int partition) {
        var splits = prepared.partitionedSplits().get(partition);
        if (splits.stream().anyMatch(split -> split.getFileDetail().getScanPartition().hasExternalLance())) {
            if (input.writeConfig() != null || input.indexReadWorker().isPresent() || splits.size() != 1
                    || !input.boundPlan().operatorBindings().isEmpty()
                    || !(input.execution() instanceof StageExecutionContext.Live)) {
                throw new IllegalArgumentException("External Lance requires its own original SELECT stage");
            }
            return Optional.of(worker -> retainedReadPlacement.supportsExternalLanceRead(
                    input.session().tenantId(), worker));
        }
        if (splits.stream().anyMatch(split -> split.hasExternalPaimonRead())) {
            if (input.writeConfig() != null || input.indexReadWorker().isPresent()
                    || !input.boundPlan().operatorBindings().isEmpty()
                    || !(input.execution() instanceof StageExecutionContext.Live)
                    || splits.stream().anyMatch(split -> !split.hasExternalPaimonRead())) {
                throw new IllegalArgumentException("External Paimon requires its own original SELECT stage");
            }
            return Optional.of(worker -> retainedReadPlacement.supportsExternalPaimonRead(
                    input.session().tenantId(), worker));
        }
        if (splits.stream().anyMatch(IcebergEqualityReadContract::isCandidate)) {
            if (input.writeConfig() != null || input.indexReadWorker().isPresent()
                    || !input.boundPlan().operatorBindings().isEmpty()) {
                throw new IllegalArgumentException("Iceberg equality requires its original READ stage");
            }
            var original = splits.stream().filter(org.pangrova.protocol.source.IcebergMixedReadContract::hasPositions)
                    .findFirst().orElseGet(() ->
                            splits.stream().filter(IcebergEqualityReadContract::isCandidate).findFirst().orElseThrow());
            for (var split : splits) IcebergEqualityReadContract.requireSameSource(original, split);
            return Optional.of(worker -> retainedReadPlacement.supportsIcebergEqualityRead(
                    original, input.session().tenantId(), worker));
        }
        if (splits.stream().anyMatch(org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec::isCandidate)) {
            if (input.writeConfig() != null || input.indexReadWorker().isPresent()
                    || !input.boundPlan().operatorBindings().isEmpty()
                    || !(input.execution() instanceof StageExecutionContext.Live)
                    || splits.stream().anyMatch(split ->
                            !org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec.isCandidate(split))) {
                throw new IllegalArgumentException("Original extent requires a separate ordinary selected stage");
            }
            return Optional.of(worker -> splits.stream().allMatch(split ->
                    retainedReadPlacement.supportsExtentRead(split, input.session().tenantId(), worker)));
        }
        if (splits.stream().anyMatch(org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract::isCandidate)) {
            if (input.writeConfig() != null || input.indexReadWorker().isPresent()
                    || !input.boundPlan().operatorBindings().isEmpty()
                    || !(input.execution() instanceof StageExecutionContext.Live)
                    || !splits.stream().allMatch(
                            org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract::isStableTarget)) {
                throw new IllegalArgumentException("Original OSS target must be a separate protected read stage");
            }
            var first = splits.get(0);
            var parent = first.getFileDetail().getScanPartition().getAcceptedSnapshot();
            if (splits.stream().anyMatch(data -> !first.getCatalog().equals(data.getCatalog())
                    || !parent.equals(data.getFileDetail().getScanPartition().getAcceptedSnapshot()))) {
                throw new IllegalArgumentException("Original OSS target cannot mix snapshots");
            }
            return Optional.of(worker -> retainedReadPlacement.supportsOssMutationTarget(
                    first, input.session().tenantId(), worker));
        }
        if (splits.stream().noneMatch(PaimonAcceptedSnapshotReadContract::needsSignedWorker)) {
            return paimonOssLogicalPlacement(input, prepared, partition);
        }
        if (input.writeConfig() != null || input.indexReadWorker().isPresent()
                || !input.boundPlan().operatorBindings().isEmpty()) {
            throw new IllegalArgumentException("Paimon snapshot history requires its original READ stage");
        }
        var tenant = input.session().tenantId();
        var history = splits.stream().filter(PaimonAcceptedSnapshotReadContract::needsSignedWorker)
                .map(split -> PaimonAcceptedSnapshotReadContract.placementSource(split, tenant)).distinct().toList();
        if (history.size() != 1 || splits.stream()
                .anyMatch(split -> !PaimonAcceptedSnapshotReadContract.needsSignedWorker(split))) {
            throw new IllegalArgumentException("Paimon snapshot history placement requires one original READ scope");
        }
        return Optional.of(worker -> retainedReadPlacement.supportsPaimonSnapshotHistory(history.get(0), worker));
    }

    private Optional<java.util.function.Predicate<WorkerInfo>> paimonOssLogicalPlacement(
            LeafDispatch input, PreparedDispatch prepared, int partition) {
        var splits = prepared.partitionedSplits().get(partition);
        if (splits.stream().noneMatch(
                PaimonOssLogicalReadContract::isCandidate)) {
            return Optional.empty();
        }
        if (input.writeConfig() != null || input.indexReadWorker().isPresent()
                || !input.boundPlan().operatorBindings().isEmpty()) {
            throw new IllegalArgumentException("Paimon OSS logical placement requires its original READ stage");
        }
        var tenant = input.session().tenantId();
        var source = PaimonOssLogicalReadContract.source(splits.get(0), tenant);
        for (var split : splits) {
            if (!source.equals(PaimonOssLogicalReadContract.source(split, tenant))) {
                throw new IllegalArgumentException("Paimon OSS logical placement requires one original retained scope");
            }
        }
        return Optional.of(worker -> retainedReadPlacement.supportsPaimonOssLogicalRead(source, worker));
    }

    private WorkerInfo selectWorker(LeafDispatch input, PreparedDispatch prepared, int partition, long work,
            Map<WorkerExecutionIdentity, Double> windowWork) {
        var bindings = input.boundPlan().operatorBindings();
        var nativeIndex = nativeIndexPlacement(input, bindings);
        if (nativeIndex.isPresent()) {
            return prepared.placement().selectMatchingScanWorker(input.session().tenantId(),
                    prepared.partitionFilePaths().get(partition), bindings, work, windowWork,
                    withReadTransport(prepared, nativeIndex).orElseThrow());
        }
        var replacement = prepared.writePlacement();
        if (replacement.isPresent()) {
            return prepared.placement().selectMatching(input.session().tenantId(), replacement.orElseThrow());
        }
        var stageWriter = frozenStageWriter(input);
        if (stageWriter.isPresent()) return selectFrozenStageWriter(input, prepared, stageWriter.orElseThrow());
        var retained = readPlacement(input, prepared, partition);
        if (retained.isPresent()) {
            return prepared.placement().selectMatchingScanWorker(input.session().tenantId(),
                    prepared.partitionFilePaths().get(partition), input.boundPlan().operatorBindings(),
                    work, windowWork, retained.orElseThrow());
        }
        if (input.indexReadWorker().isPresent()) return selectIndexReadWorker(input, prepared);
        String tenantId = input.session().tenantId();
        if (work > 0) {
            return prepared.placement().selectScanWorker(
                    tenantId, prepared.partitionFilePaths().get(partition), bindings, work, windowWork);
        }
        return prepared.placement().selectForBindings(tenantId, List.of(), bindings);
    }

    private Optional<java.util.function.Predicate<WorkerInfo>> nativeIndexPlacement(
            LeafDispatch input, List<OperatorBinding> bindings) {
        boolean index = bindings.stream().flatMap(binding -> binding.getArtifactsList().stream())
                .anyMatch(org.pangrova.protocol.v2.ArtifactBinding::hasOriginalIndexStorage);
        boolean generated = bindings.stream().anyMatch(
                org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement::requiresRole);
        if (!index && !generated) return Optional.empty();
        if (input.writeConfig() != null || input.indexReadWorker().isPresent()
                || input.synchronousInsert().isPresent()) {
            throw new IllegalArgumentException("Versioned artifact retrieval cannot borrow another task's placement");
        }
        return Optional.of(worker ->
                (!index || retainedReadPlacement.supportsNativeIndexRead(input.session().tenantId(), bindings, worker))
                && (!generated || retainedReadPlacement.supportsGeneratedValuesRead(
                        input.session().tenantId(), bindings, worker)));
    }

    private Optional<java.util.function.Predicate<WorkerInfo>> originalOssReplacement(LeafDispatch input) {
        return retainedReadPlacement.originalWritePlacement(input.writeConfig(), input.session().tenantId(),
                input.boundPlan().operatorBindings())
                .map(placement -> frozenStageWriter(input)
                        .map(frozen -> placement.and(worker -> matchesFrozenStageWriter(frozen, worker)))
                        .orElse(placement));
    }

    private static Optional<org.pangrova.query.api.session.StageImportWritePermit.FrozenNativeWriter>
            frozenStageWriter(LeafDispatch input) {
        return input.session().stageImportWrite().flatMap(
                org.pangrova.query.api.session.StageImportWritePermit::frozenNativeWriter);
    }

    private static WorkerInfo selectFrozenStageWriter(LeafDispatch input, PreparedDispatch prepared,
            org.pangrova.query.api.session.StageImportWritePermit.FrozenNativeWriter target) {
        return prepared.placement().selectMatching(input.session().tenantId(), candidate ->
                matchesFrozenStageWriter(target, candidate)
                        && org.pangrova.scheduler.placement.WorkerCapabilityMatcher.supports(
                                candidate.capabilityInventory(), input.boundPlan().operatorBindings()));
    }

    static boolean matchesFrozenStageWriter(
            org.pangrova.query.api.session.StageImportWritePermit.FrozenNativeWriter target, WorkerInfo worker) {
        var identity = worker.workerExecutionIdentity();
        return worker.workerId().equals(target.workerId())
                && identity.admissionDomainId().equals(target.admissionDomainId())
                && identity.incarnationId().equals(target.incarnationId())
                && worker.healthState() == org.pangrova.scheduler.api.enums.HealthState.ACTIVE
                && org.pangrova.common.crypto.Sha256Digests.matchesSha256(
                        worker.capabilityInventory().toByteArray(), target.inventorySha256());
    }

    private static WorkerInfo selectIndexReadWorker(LeafDispatch input, PreparedDispatch prepared) {
        var target = input.indexReadWorker().orElseThrow();
        // Recheck the independently qualified actual process at the normal placement/issuance boundary.
        return prepared.placement().selectMatching(input.session().tenantId(),
                candidate -> NativePartitionReadPlanner.matches(target, candidate));
    }

    private static int stageParallelism(LeafDispatch input) {
        var stage = input.dag().findStage(input.plan().stageId());
        return stage == null ? input.plan().parallelism() : stage.physicalTaskCount();
    }

    private SubmitTaskRequest buildTaskRequest(
            LeafDispatch input, PreparedDispatch prepared, int partition,
            WorkerInfo selectedWorker, List<OperatorBinding> taskBindings, StageResourceGrant limit) {
        var attempt = org.pangrova.protocol.rest.task.TaskAttemptDescriptor.of(
                input.planEpoch(), 0);
        var sources = prepared.exchangeInputs().bind(partition, localShuffle ? selectedWorker : null);
        List<DataSplit> taskSplits = prepared.partitionedSplits().get(partition);
        nativeIndexPlacement(input, taskBindings).ifPresent(placement -> {
            if (!placement.test(selectedWorker)) {
                throw new IllegalStateException("Selected Worker no longer qualifies for this exact Native index read");
            }
        });
        if (input.writeConfig() != null) {
            prepared.writePlacement().ifPresent(placement -> {
                if (!placement.test(selectedWorker)) {
                    throw new IllegalStateException("Original Lance OSS overwrite Worker is no longer qualified");
                }
            });
            input.synchronousInsert().ifPresent(proof -> {
                if (!proof.supportsWorker(selectedWorker)) {
                    throw new IllegalArgumentException(
                            "Synchronous INSERT Worker differs from its qualified inventory");
                }
            });
            var request = stampMaterialization(input.execution(), TaskRequestFactory.buildDmlWriteRequest(
                    new TaskRequestFactory.DmlWriteTask(
                            input.session(), prepared.literalPlans().isEmpty()?prepared.stagePlan():prepared.literalPlans().get(partition),
                            dmlResourceGrant(input, limit), sources, taskBindings,
                            taskSplits, input.writeConfig(),
                            taskTimeoutSeconds, attempt), prepared.literalPlans().isEmpty()?0:partition));
            input.synchronousInsert().ifPresent(proof -> proof.requireTask(request.taskRequest()));
            return request;
        }
        boolean lanceOssRead = taskSplits.stream().anyMatch(split ->
                org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract.isCandidate(split)
                        || org.pangrova.protocol.catalog.ExternalLanceReadQualification.isCandidate(split));
        boolean extentRead = taskSplits.stream().anyMatch(
                org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec::isCandidate);
        if ((lanceOssRead || extentRead)
                && !retainedFormatPlacement(input, prepared, partition).orElseThrow().test(selectedWorker)) {
            throw new IllegalStateException("Original OSS target Worker is no longer qualified");
        }
        var grant = lanceOssRead || extentRead ? limit.toBuilder().clearObjectStoreWriteBytes().build() : limit;
        var result = stampMaterialization(input.execution(), TaskRequestFactory.buildLeafTaskRequest(
                new TaskRequestFactory.LeafTask(
                        input.execution(), prepared.stagePlan(),
                        new TaskStage(input.plan().stageId(), TaskPurpose.valueOf(input.plan().taskType())),
                        partition, grant, sources,
                        prepared.shuffleConfig(), taskSplits,
                        org.pangrova.execution.api.deadline.StageTaskDeadline.after(
                                java.time.Duration.ofSeconds(taskTimeoutSeconds), java.time.Instant.now()),
                        attempt, taskBindings,
                        shuffleHandle(input.dag(), input.plan().stageId()),
                        resultColumnTypes(input, taskSplits)), input.buildKeyOrdinals()));
        if (extentRead) {
            org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec.requireTask(result.taskRequest());
        }
        return result;
    }

    private static List<ResultColumnLogicalType> resultColumnTypes(LeafDispatch input, List<DataSplit> taskSplits) {
        var original = input.boundPlan().resultColumnTypes();
        if (!(input.indexReadWorker().orElse(null) instanceof OfficialReadTarget)) return original;
        if (taskSplits.size() != 1 || !taskSplits.get(0).getFileDetail().hasLanceOfficialIndex()) {
            throw new IllegalArgumentException("Original ranked result requires its exact selected task");
        }
        try {
            return NativeOfficialIndexReadCodec.resultColumnTypes(
                    SubstraitPlanCodec.parse(input.boundPlan().planBytes()), original);
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Invalid original ranked result plan", malformed);
        }
    }

    private static SubmitTaskRequest stampMaterialization(StageExecutionContext execution, SubmitTaskRequest request) {
        return execution instanceof StageExecutionContext.Live live && live.materializationScan().isPresent()
                ? TaskDispatchAuthority.bindMaterialization(request, live.materializationScan().orElseThrow())
                : request;
    }

    private static StageResourceGrant dmlResourceGrant(LeafDispatch input, StageResourceGrant limit) {
        long heap = input.execution() instanceof StageExecutionContext.Live live
                ? live.sdkWrite().map(plan -> plan.workerHeapBytes()).orElse(0L) : 0L;
        return org.pangrova.coordinator.scheduler.placement.TaskMemoryGrant.forWrite(
                limit, heap, MAX_DML_MEMORY_BYTES);
    }

    void populateDispatchRecords(
            List<DAGDispatchEngine.PartitionDispatch> pds, Stage stage,
            List<StageDispatchRecord> dispatched,
            ConcurrentHashMap<Integer, DispatchResult> results) {
        List<StageDispatchRecord> cohort = pds.size() <= 1 ? dispatched : new ArrayList<>(pds.size());
        DispatchResult first = null;
        try {
            for (DAGDispatchEngine.PartitionDispatch pd : pds) {
                if (pd.winner() != null) continue;
                DispatchResult r = pd.future().join();
                var attempt = pd.request().taskRequest().getAttempt();
                if (stage.shuffleHandle() != null
                        && !stage.shuffleHandle().endpoints().isEmpty()) {
                    if (!attempt.hasExecutionOwner()) {
                        throw new IllegalStateException(
                                "External shuffle producer is missing execution owner");
                    }
                    stage.bindShuffleExecutionIdentity(
                            attempt.getPlanEpoch(), attempt.getExecutionOwner());
                }
                cohort.add(new StageDispatchRecord(
                        stage.stageId(), r, pd.workerHttpPort(), pd.workerTransportPort(),
                        pd.request()));
                if (first == null) first = r;
            }
        } finally {
            // Keep the admitted prefix available to failure cleanup, with one shared snapshot copy per cohort.
            if (cohort != dispatched) dispatched.addAll(cohort);
            if (first != null) results.put(stage.stageId(), first);
        }
    }

    /** Registers the whole exact cohort before any buffered or recovered terminal signal is delivered. */
    void registerCohort(List<DAGDispatchEngine.PartitionDispatch> cohort, Stage stage) {
        cohort.forEach(partition -> stage.addTaskId(partition.winner() == null
                ? partition.future().join().taskId() : partition.winner().getAttempt().getTaskId()));
    }

    void restoreWinners(List<DAGDispatchEngine.PartitionDispatch> cohort, Stage stage) {
        cohort.stream().filter(partition -> partition.winner() != null)
                .forEach(partition -> stage.onTaskFinished(partition.winner().getAttempt().getTaskId()));
    }

    void registerTasks(
            List<DAGDispatchEngine.PartitionDispatch> pds, Stage stage,
            StageExecutionContext execution) {
        for (DAGDispatchEngine.PartitionDispatch pd : pds) {
            if (pd.winner() != null) {
                continue;
            }
            DispatchResult r = pd.future().join();
            taskStageRegistrar.register(execution.executionId(), r.taskId(), stage);

        }
    }

    private List<List<OperatorBinding>> materializeArtifactBindings(
            StageExecutionContext execution, List<OperatorBinding> bindings, List<List<DataSplit>> taskSplits) {
        if (artifactBindingResolver == null) {
            throw new IllegalStateException("artifact retrieval plan has no durable metadata resolver");
        }
        var anchor = execution instanceof StageExecutionContext.Live live
                ? live.queryAnchor().map(value -> new PublishedGenerationBindingResolver.LiveRead(
                        value, live.principal()))
                : Optional.<PublishedGenerationBindingResolver.LiveRead>empty();
        return artifactBindingResolver.materializeForTasks(execution.tenantId(), anchor, bindings, taskSplits).stream()
                .map(GenerationPartitionResources::bind).toList();
    }

    private static List<SourceObjectSplits> groupSourceObjects(List<QuerySplit> splits) {
        var grouped = new java.util.LinkedHashMap<String, List<QuerySplit>>();
        for (var split : splits) {
            grouped.computeIfAbsent(split.data().getDataObjectId(), ignored -> new ArrayList<>()).add(split);
        }
        return grouped.values().stream()
                .map(group -> new SourceObjectSplits(group, placementWork(group)))
                .toList();
    }

    private static long placementWork(List<QuerySplit> splits) {
        long total = 0L;
        for (var split : splits) {
            total += Math.min(Long.MAX_VALUE - total, split.estimatedPlacementWeight());
        }
        return total;
    }

    /** Keeps every split of one immutable source object on one Native task. */
    private static List<List<QuerySplit>> partitionArtifactSplits(
            List<SourceObjectSplits> groups, int numPartitions) {
        return StageSplitPartitions.partitionSplits(groups, numPartitions, SourceObjectSplits::weight)
                .stream().map(partition -> partition.stream().flatMap(group -> group.splits().stream()).toList())
                .toList();
    }

    private static org.pangrova.shuffle.api.ShuffleHandle shuffleHandle(
            StageDAG dag, int stageId) {
        Stage stage = dag.findStage(stageId);
        return stage == null ? null : stage.shuffleHandle();
    }

    static org.pangrova.protocol.rest.config.ShuffleConfig buildShuffleConfig(
            StageNode plan, StageDAG dag) {
        return buildShuffleConfig(plan, dag, false);
    }

    static org.pangrova.protocol.rest.config.ShuffleConfig buildShuffleConfig(
            StageNode plan, StageDAG dag, boolean remoteShuffle) {
        return buildShuffleConfig(plan, dag, remoteShuffle, false);
    }

    static org.pangrova.protocol.rest.config.ShuffleConfig buildShuffleConfig(
            StageNode plan, StageDAG dag, boolean remoteShuffle, boolean localShuffle) {
        StageEdge downstreamEdge = dag.findDownstreamEdge(plan.stageId());
        if (downstreamEdge == null) {
            return null;
        }
        requireDistribution(downstreamEdge, remoteShuffle);
        StageNode downstreamNode = dag.findStageNode(downstreamEdge.downstreamStageId());
        if (downstreamNode == null) {
            return null;
        }
        int numPartitions = downstreamEdge.partitionCount();
        if (numPartitions != downstreamNode.parallelism()) {
            throw new IllegalStateException(
                    "Exchange partition count does not match downstream parallelism: exchange="
                            + downstreamEdge.exchangeId()
                            + ", partitions=" + numPartitions
                            + ", downstreamParallelism=" + downstreamNode.parallelism());
        }
        return new org.pangrova.protocol.rest.config.ShuffleConfig(
                downstreamEdge.batchSerde().name().substring("BATCH_SERDE_".length()), null, 0,
                remoteShuffle ? "MEMORY_AND_REMOTE" : localShuffle ? "MEMORY_AND_DISK" : "MEMORY_ONLY",
                numPartitions,
                downstreamEdge.distributionKeys());
    }

    private static void requireDistribution(StageEdge downstreamEdge, boolean remoteShuffle) {
        if (downstreamEdge.shuffleType() == org.pangrova.planner.enums.ShuffleType.ANY
                || downstreamEdge.shuffleType() == org.pangrova.planner.enums.ShuffleType.RANGE) {
            throw new IllegalArgumentException(
                    "Unsupported materialized shuffle distribution: "
                            + downstreamEdge.shuffleType());
        }
        if (remoteShuffle && downstreamEdge.shuffleType() == org.pangrova.planner.enums.ShuffleType.BROADCAST) {
            throw new IllegalArgumentException(
                    "External shuffle does not support distribution: "
                            + downstreamEdge.shuffleType());
        }
    }
}
