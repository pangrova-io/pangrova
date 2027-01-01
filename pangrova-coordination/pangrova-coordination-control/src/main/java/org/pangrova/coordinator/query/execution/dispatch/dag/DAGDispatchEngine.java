package org.pangrova.coordinator.query.execution.dispatch.dag;

import org.pangrova.coordinator.query.execution.dispatch.shuffle.AdaptiveShuffleInputs;
import org.pangrova.shuffle.api.coordinator.ExternalShuffleDescriptorEncoder;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.DAGCompletionEvaluator;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.execution.stage.QueryExecutionScope;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.query.api.enums.StageState;
import org.pangrova.query.api.stage.StageCompletionCallback;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.planner.analysis.SplitSourceDescriptor;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.DispatchCanceller;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.StageLifecycleEvent;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.StageLifecycleHandler;
import org.pangrova.coordinator.query.execution.dispatch.dag.retrieval.RetrievalGenerationResolver;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.DAGStagePlanBinder;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.DAGLifecycleController;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.DAGExecutionState;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.BuildFilterGate;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableStageRuntime;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.RetainedQueryRecoveryPlanner;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurablePartitionRequest.StageRequestPlan;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.shuffle.api.coordinator.RecoverableShuffleControl;
import org.pangrova.shuffle.api.coordinator.ShuffleTaskAccess;
import org.pangrova.shuffle.api.coordinator.ShuffleLifecycleEvidence;
import org.pangrova.coordinator.query.execution.dispatch.shuffle.CoordinatorShuffleTaskGrantBinder;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.StageSplitFetcher;
import org.pangrova.coordinator.query.stage.Stage;
import org.pangrova.coordinator.query.stage.StageDAG;
import org.pangrova.coordinator.query.stage.StageNode;
import org.pangrova.coordinator.query.task.QueryOperatorStatsRegistry;
import org.pangrova.coordinator.query.task.QueryStageObservations;
import org.pangrova.coordinator.task.TaskCancelRetrier;
import org.pangrova.query.profiling.enums.DispatchPhase;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.coordinator.query.task.observation.SynchronousInsertObservation;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.query.api.error.QueryFailure;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Drives asynchronous event-based dispatch for multi-stage queries. */
@ThreadSafe
public final class DAGDispatchEngine implements StageCompletionCallback, AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(DAGDispatchEngine.class);

    private final PipelineConfig pipelineConfig;
    private final boolean remoteShuffle;
    private final LeafStageDispatcher leafStageDispatcher;
    private final DAGStagePlanBinder stagePlanBinder;
    private final StageSplitFetcher stageSplitFetcher;
    private final AdaptiveShuffleInputs adaptiveShuffleInputs;
    private final DownstreamStageScheduler downstreamStageScheduler;
    private final LateProbeFilterDelivery lateProbeFilters;
    private final ScheduledExecutorService deadlines = ManagedExecutorFactory.newScheduledThreadPool(
            "dag-dispatch-deadline", 2);
    private final DAGLifecycleController lifecycle;
    private final NativePartitionReadPlanner nativeReadPlanner;
    private final NativeReadReceiptPorts nativeReadReceiptPorts;
    private final org.pangrova.coordinator.query.audit.SourceSnapshotObserver sourceSnapshots;
    private volatile QueryOperatorStatsRegistry operatorStats;
    private final org.pangrova.coordinator.query.execution.dispatch.dag.runtime.DurableDAGControl durableControl;

    /** Creates a dispatch engine with the supplied execution dependencies. */
    public DAGDispatchEngine(
            DAGDispatchContext dependencies,
            List<StageLifecycleHandler> handlers,
            org.pangrova.coordinator.query.execution.split.StageSplitSource splitFetcher,
            PublishedGenerationBindingResolver artifactResolver,
            org.pangrova.coordinator.generation.read.GeneratedValueReadResolver generatedValueReads) {
        this(dependencies, handlers, splitFetcher, artifactResolver, generatedValueReads,
                new TaskCancelRetrier(dependencies.dispatcher(), dependencies.taskTracker())::cancelWithRetry);
    }

    /** Shares the query owner's exact-attempt cancellation without borrowing its retry state. */
    public DAGDispatchEngine(
            DAGDispatchContext dependencies,
            List<StageLifecycleHandler> handlers,
            org.pangrova.coordinator.query.execution.split.StageSplitSource splitFetcher,
            PublishedGenerationBindingResolver artifactResolver,
            org.pangrova.coordinator.generation.read.GeneratedValueReadResolver generatedValueReads,
            TaskCancelRetrier.CancelTask cancelTask) {
        DispatchCanceller canceller = new DispatchCanceller(dependencies.taskTracker(), cancelTask);
        this.pipelineConfig = dependencies.pipelineConfig();
        remoteShuffle = dependencies.shuffleLifecycleManager() instanceof ShuffleTaskAccess;
        var externalShuffle = dependencies.shuffleLifecycleManager()
                instanceof RecoverableShuffleControl control ? control : null;
        if ((artifactResolver == null) != (generatedValueReads == null)) {
            throw new IllegalArgumentException("Published and generated value readers must be configured together");
        }
        this.stagePlanBinder = new DAGStagePlanBinder(new RetrievalGenerationResolver(artifactResolver),
                generatedValueReads);
        this.stageSplitFetcher = new StageSplitFetcher(dependencies.catalogRegistry(), splitFetcher);
        this.nativeReadReceiptPorts = dependencies.nativeReadReceiptPorts();
        this.nativeReadPlanner = new NativePartitionReadPlanner(
                dependencies.catalogRegistry(), dependencies.nativeReadReceiptPorts());
        this.sourceSnapshots = dependencies.sourceSnapshotObserver();
        this.adaptiveShuffleInputs = new AdaptiveShuffleInputs(dependencies.adaptiveQueryConfig());
        this.downstreamStageScheduler = new DownstreamStageScheduler(dependencies.taskTracker());
        this.lateProbeFilters = new LateProbeFilterDelivery(dependencies.dispatcher(), dependencies.taskTracker());
        this.lifecycle = new DAGLifecycleController(
                dependencies.dispatcher(), canceller,
                dependencies.shuffleLifecycleManager(), dependencies.lineageEmitter(),
                handlers);
        this.leafStageDispatcher = new LeafStageDispatcher(
                dependencies.dispatcher(), dependencies.stateJournal(), dependencies.taskTimeoutSeconds(),
                canceller, lifecycle::registerTask,
                new LeafStageDispatcher.LeafDispatchOptions(
                        artifactResolver, pipelineConfig.localShuffle(),
                        externalShuffle instanceof ExternalShuffleDescriptorEncoder encoder ? encoder : null,
                        remoteShuffle,
                        dependencies.shuffleLifecycleManager()
                                instanceof ShuffleTaskAccess grants
                                        ? new CoordinatorShuffleTaskGrantBinder(grants)::bind
                                        : java.util.function.UnaryOperator.identity(),
                        dependencies.nativeReadReceiptPorts()));
        this.durableControl = new org.pangrova.coordinator.query.execution.dispatch.dag.runtime.DurableDAGControl(
                lifecycle, externalShuffle);
    }

    /** A selected equality read has one original task and cannot consume a producer exchange. */
    public boolean prefersSingleReadRoot(QuerySession session, org.pangrova.planner.analysis.PlannedQuery plan) {
        return session.snapshotReadFence().isEmpty() && nativeReadPlanner.prefersScalarRoot(plan);
    }

    /** Returns whether the selected shuffle transport accepts broadcast exchange. */
    public boolean supportsBroadcastExchange() {
        return !remoteShuffle;
    }

    /** True only for the existing external Shuffle owner that supplies retained allocation evidence. */
    /** The same configured optimizer policy used by ordinary Native stage scheduling. */
    public org.pangrova.planner.adaptivequery.AdaptiveQueryConfig recoveryAdaptivePolicy() {
        return adaptiveShuffleInputs.configuredPolicy();
    }

    public boolean supportsRecoveryCheckpoint() {
        return !pipelineConfig.localShuffle() && durableControl.supportsRecovery();
    }

    /** Attaches the bounded diagnostics used by the query profile. */
    public void setOperatorStatsRegistry(QueryOperatorStatsRegistry registry) {
        operatorStats = registry;
    }

    /**
     * Admits a task-level retry before its replacement is dispatched.
     * See {@link
     * org.pangrova.coordinator.query.execution.dispatch.dag.runtime.DAGLifecycleController#tryPrepareTaskRetry}.
     */
    public boolean tryPrepareTaskRetry(String queryId, String failedTaskId,
            String retryTaskId, int maxRetries) {
        return lifecycle.tryPrepareTaskRetry(queryId, failedTaskId, retryTaskId, maxRetries);
    }

    /** Reverts an uncommitted retry reservation after dispatch failed. */
    public void rollbackTaskRetry(String queryId, String failedTaskId, String retryTaskId) {
        lifecycle.rollbackTaskRetry(queryId, failedTaskId, retryTaskId);
    }

    /** Replays through this engine's same listener and ordinary root scheduling. */
    public CompletableFuture<DispatchResult> startDurable(DurableStageRuntime runtime) {
        return durableControl.start(runtime, state -> {
            scheduleRootStages(state, registerListeners(state));
        });
    }

    /** Schedules a live DAG and publishes its OUTPUT endpoint after Worker acknowledgement. */
    public CompletionStage<DispatchResult> start(
            QuerySession session,
            StageDAG dag,
            SqlCompiler compiler,
            WorkerSelector workerSelector,
            long timeoutMs,
            QueryExecutionScope queryContext,
            Consumer<DispatchResult> resultReadySink) {
        return start(session, dag, compiler, workerSelector, timeoutMs, queryContext, Optional.empty(),
                resultReadySink);
    }

    /** Schedules the original protected compile, with an optional live synchronous write-input observation. */
    public CompletionStage<DispatchResult> start(
            QuerySession session, StageDAG dag, SqlCompiler compiler, WorkerSelector workerSelector,
            long timeoutMs, QueryExecutionScope queryContext,
            Optional<SynchronousInsertObservation> synchronousInsert, Consumer<DispatchResult> resultReadySink) {
        return start(session, dag, compiler, workerSelector, timeoutMs, queryContext, synchronousInsert,
                Optional.empty(), resultReadySink);
    }

    /** Schedules the ordinary live DAG with optional immutable, non-authorizing original query evidence. */
    public CompletionStage<DispatchResult> start(
            QuerySession session, StageDAG dag, SqlCompiler compiler, WorkerSelector workerSelector,
            long timeoutMs, QueryExecutionScope queryContext,
            Optional<SynchronousInsertObservation> synchronousInsert, Optional<ShuffleLifecycleEvidence> evidence,
            Consumer<DispatchResult> resultReadySink) {
        synchronousInsert.ifPresent(proof -> SynchronousInsertStage.requireTopology(proof, dag, queryContext));
        var live = originalLiveScope(session, queryContext);
        var filters = queryContext == null || queryContext.writeConfig() != null ? List.<BuildFilterGate>of()
                : BuildFilterGate.forLiveQuery(dag);
        DAGExecutionState state = DAGExecutionState.create(live, dag,
                compiler, pipelineConfig.localShuffle() && !dag.stageEdges().isEmpty()
                        ? new org.pangrova.coordinator.scheduler.placement.LocalShufflePlacement(workerSelector)
                        : workerSelector, null, resultReadySink, filters, synchronousInsert);
        lifecycle.registerQuery(session.queryId(), dag, queryContext);
        lifecycle.registerLiveExecution(state);
        try {
            evidence.ifPresent(observer -> durableControl.observeOriginal(state, observer));
            if (!state.completion().isDone()) {
                scheduleRootStages(state, registerListeners(state));
                armDeadline(state.completion(), timeoutMs, () -> new PangrovaException(
                        PangrovaErrorCode.RUNTIME_QUERY_TIMEOUT,
                        "DAG dispatch timed out [queryId=" + state.queryId() + "]"));
            }
        } catch (RuntimeException | LinkageError failure) {
            state.completion().completeExceptionally(failure);
        }
        return finishLiveDispatch(state);
    }

    private CompletionStage<DispatchResult> finishLiveDispatch(DAGExecutionState state) {
        return state.completion().handle((result, failure) -> {
            if (failure == null) return result;
            if (failure instanceof CancellationException cancelled) throw cancelled;
            var dispatchFailure = DispatchCanceller.wrapIfNeeded(failure, state.queryId());
            try {
                lifecycle.failDispatch(state.queryId(), state.dag(), state.cancelled(), state.dispatched());
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != dispatchFailure) dispatchFailure.addSuppressed(cleanup);
            }
            throw dispatchFailure;
        });
    }

    /** Starts only the never-issued result on the existing Worker ACK and status-report lifecycle. */
    public CompletionStage<DispatchResult> continueOriginalResult(
            org.pangrova.coordinator.query.execution.dispatch.dag.control.OriginalResultIssuanceGate gate,
            WorkerSelector selector, java.util.function.Predicate<org.pangrova.coordinator.worker.WorkerInfo> placement,
            long timeoutMs, Runnable onCommitted, Consumer<DispatchResult> resultReady) {
        var execution = gate.execution();
        var dag = gate.originalResultDag();
        var session = execution.session();
        var stage = dag.stageEntities().get(0);
        var state = DAGExecutionState.create(execution, dag, null, selector, null, acknowledged -> {
            if (acknowledged.resultEndpoint() == null) {
                throw new IllegalStateException("Recovered SQL returned no original result endpoint");
            }
            resultReady.accept(acknowledged);
        });
        lifecycle.registerQuery(session.queryId(), dag, QueryExecutionScope.readOnly(session));
        lifecycle.registerLiveExecution(state);
        try {
            var observations = registerListeners(state);
            if (!state.completion().isDone() && stage.stateMachine().tryTransitionTo(StageState.SCHEDULING)) {
                var partitions = leafStageDispatcher.dispatchRecoveredOutput(gate, selector, placement, onCommitted);
                awaitStageDispatch(stage, dag.findStageNode(stage.stageId()), partitions, state, observations);
                armDeadline(state.completion(), timeoutMs, () -> new PangrovaException(
                        PangrovaErrorCode.RUNTIME_QUERY_TIMEOUT, "Original query result continuation timed out"));
            }
        } catch (RuntimeException | LinkageError failure) {
            state.completion().completeExceptionally(failure);
        }
        return finishLiveDispatch(state);
    }

    /** Runs only the reserved COMPUTE; never schedules the result from the ordinary ready-stage loop. */
    public CompletionStage<ShuffleCommitReceipt> continueOriginalCompute(
            RetainedQueryRecoveryPlanner.PreparedAdaptive prepared,
            RetainedQueryRecoveryPlanner.RegisteredAdaptiveCompute registered, WorkerSelector selector,
            java.util.function.Predicate<org.pangrova.coordinator.worker.WorkerInfo> qualification,
            long timeoutMs, Runnable onCommitted) {
        var execution = prepared.execution();
        var dag = prepared.originalAdaptiveDag();
        var stage = dag.findStage(prepared.registration().stageId());
        var state = DAGExecutionState.create(execution, dag, null, selector, null, ignored -> { });
        try {
            lifecycle.registerQuery(execution.executionId(), dag, QueryExecutionScope.readOnly(execution.session()));
        } catch (RuntimeException | LinkageError failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeAll(failure, registered::close);
            throw failure;
        }
        try {
            lifecycle.registerLiveExecution(state);
            var observations = registerListeners(state, (changed, next, observed) -> {
                if (changed != stage) {
                    throw new IllegalStateException("Adaptive compute phase cannot issue the original result");
                }
                if (next == StageState.FAILED) {
                    var failure = state.dispatchFailures().remove(stage.stageId());
                    if (failure == null) {
                        var workerFailure = stage.lastError();
                        failure = new PangrovaException(PangrovaErrorCode.RUNTIME_TASK_FAILED,
                                workerFailure == null ? "Original adaptive compute failed" : workerFailure.message());
                    }
                    state.completion().completeExceptionally(failure);
                } else if (next == StageState.FINISHED) {
                    fireHandlerEvent(stage, state, StageLifecycleHandler::onFinished);
                    // A Worker ACK or a stage terminal report alone is not Shuffle publication.
                    stage.publishedShuffle();
                    if (!lifecycle.retireRecoveredCompute(state)) {
                        throw new IllegalStateException("Original adaptive compute lost its active DAG");
                    }
                    state.completion().complete(null);
                }
            });
            if (!state.completion().isDone() && stage.stateMachine().tryTransitionTo(StageState.SCHEDULING)) {
                stage.bindShuffleAllocation(registered.handle(), prepared.registration().planEpoch());
                var issued = leafStageDispatcher.dispatchRecoveredCompute(
                        prepared, registered, selector, qualification, onCommitted);
                awaitStageDispatch(stage, dag.findStageNode(stage.stageId()), issued, state, observations);
                armDeadline(state.completion(), timeoutMs, () -> new PangrovaException(
                        PangrovaErrorCode.RUNTIME_QUERY_TIMEOUT, "Original adaptive compute continuation timed out"));
            }
        } catch (RuntimeException | LinkageError failure) {
            state.completion().completeExceptionally(failure);
        }
        return state.completion().whenComplete((ignored, failure) -> {
            if (failure != null && lifecycle.owns(state.queryId(), dag)) {
                org.pangrova.common.lifecycle.ResourceCloser.closeAll(failure,
                        () -> lifecycle.failDispatch(state.queryId(), dag, state.cancelled(), state.dispatched()));
            }
        }).thenApply(ignored -> stage.publishedShuffle().receipt())
                .whenComplete((receipt, failure) -> org.pangrova.common.lifecycle.ResourceCloser
                        .closeAll(failure, registered::close));
    }

    static StageExecutionContext.Live originalLiveScope(QuerySession session, QueryExecutionScope scope) {
        if (scope == null) return new StageExecutionContext.Live(session);
        if (!(scope.execution() instanceof StageExecutionContext.Live actual) || !actual.session().equals(session)) {
            throw new IllegalStateException("Live DAG scope differs from its actual query session");
        }
        // Ordinary SDK writes carry the original table owner in this same live scope.
        // Rebuilding it from the session alone discards admission and its writer-cohort constraint.
        return actual;
    }

    /** Arms a deadline owned by the execution engine and removes it on completion. */
    public void armDeadline(CompletableFuture<?> completion, long timeoutMs,
            Supplier<? extends RuntimeException> failure) {
        if (completion.isDone()) return;
        var deadline = deadlines.schedule(() -> completion.completeExceptionally(failure.get()),
                timeoutMs, TimeUnit.MILLISECONDS);
        completion.whenComplete((result, caught) -> deadline.cancel(false));
    }

    private QueryStageObservations registerListeners(DAGExecutionState state) {
        return registerListeners(state, (stage, next, observations) ->
                onStateChange(stage, next, state, observations));
    }

    @FunctionalInterface
    private interface StageTransition {
        void observe(Stage stage, StageState next, QueryStageObservations observations);
    }

    private QueryStageObservations registerListeners(DAGExecutionState state, StageTransition transition) {
        var registry = operatorStats;
        var observations = registry != null && state.execution() instanceof StageExecutionContext.Live
                ? registry.beginExecution(state.queryId(), state.dag()) : null;
        if (observations != null) lifecycle.observeTaskSelections(state.queryId(), state.dag(), observations);
        for (Stage stage : state.dag().stageEntities()) {
            stage.stateMachine().addStateChangeListener((id, previous, next) -> {
                if (!lifecycle.owns(state.queryId(), state.dag()) || state.cancelled().get()) return;
                if (observations != null) {
                    observations.record(stage.stageId(), stage.currentGeneration(), previous, next);
                }
                updateRunningCount(previous, next, state.runningStageCount());
                try {
                    transition.observe(stage, next, observations);
                } catch (Exception | LinkageError failure) {
                    LOG.error("event=stage_listener_exception stageId={} queryId={}"
                                    + " transition={}→{} error={}",
                            id, state.queryId(), previous, next,
                            failure.getMessage(), failure);
                    state.cancelled().set(true);
                    state.completion().completeExceptionally(failure);
                }
            });
        }
        return observations;
    }

    private void onStateChange(
            Stage stage, StageState next, DAGExecutionState state, QueryStageObservations observations) {
        switch (next) {
            case RUNNING -> onStageRunning(state, observations);
            case FINISHED -> {
                fireHandlerEvent(stage, state, StageLifecycleHandler::onFinished);
                var filter = state.filterForBuild(stage.stageId());
                if (filter != null) {
                    filter.onFinished(stage);
                    lateProbeFilters.buildPublished(state, filter);
                }
                onStageFinished(state, observations);
            }
            case FAILED -> onFailedState(stage, state, observations);
            default -> {
            }
        }
    }

    private void onFailedState(Stage stage, DAGExecutionState state, QueryStageObservations observations) {
        fireHandlerEvent(stage, state, StageLifecycleHandler::onFailed);
        if (stage.stateMachine().getState() == StageState.PLANNED) {
            state.dispatchFailures().remove(stage.stageId());
            LOG.info("event=stage_retry_reschedule queryId={} stageId={} retryCount={}",
                    state.queryId(), stage.stageId(), stage.retryCount());
            scheduleStage(stage, state, observations);
            return;
        }
        state.cancelled().set(true);
        onStageFailed(stage, state, state.dispatchFailures().remove(stage.stageId()));
    }

    private static void updateRunningCount(
            StageState previous,
            StageState next,
            AtomicInteger runningCount) {
        if (next == StageState.RUNNING) {
            runningCount.incrementAndGet();
        } else if (previous == StageState.RUNNING
                && isRunningExit(next)) {
            runningCount.decrementAndGet();
        }
    }

    private static boolean isRunningExit(StageState state) {
        return state == StageState.FLUSHING
                || state == StageState.FINISHED
                || state == StageState.FAILED
                || state == StageState.CANCELLED;
    }

    private void fireHandlerEvent(
            Stage stage,
            DAGExecutionState state,
            java.util.function.BiConsumer<StageLifecycleHandler,
                    StageLifecycleEvent> call) {
        lifecycle.fireStageEvent(
                stage, state.dag(), state.queryId(),
                state.execution(),
                call);
    }

    private void scheduleRootStages(DAGExecutionState state, QueryStageObservations observations) {
        List<Stage> roots = state.dag().rootStageEntities();
        if (roots.isEmpty()) {
            throw new IllegalStateException(
                    "DAG has no root stages for query " + state.queryId());
        }
        roots.forEach(stage -> scheduleStage(stage, state, observations));
        if (state.buildFilters().isEmpty()) return;

        long waitStarted = observations == null ? 0L : observations.elapsedNanos();
        long deadlineNanos = System.nanoTime() + BuildFilterGate.MAX_WAIT_NANOS;
        for (var gate : state.buildFilters()) {
            releaseFilteredProbe(gate, state, observations, waitStarted, deadlineNanos);
        }
    }

    private void releaseFilteredProbe(BuildFilterGate gate, DAGExecutionState state,
            QueryStageObservations observations, long waitStarted, long deadlineNanos) {
        gate.releaseProbe(state.completion(), deadlines, deadlineNanos).thenAccept(release -> {
            try {
                var probe = state.dag().findStage(gate.plan().probeStageId());
                if (observations != null) {
                    observations.recordRuntimeFilterWait(gate.plan().buildStageId(), probe.stageId(),
                            probe.currentGeneration(), waitStarted, release.outcome(), release.rangeCount());
                }
                if (!state.completion().isDone() && !state.cancelled().get()
                        && lifecycle.owns(state.queryId(), state.dag())) {
                    requestReadyDownstream(state, observations);
                }
            } catch (RuntimeException | LinkageError failure) {
                state.cancelled().set(true);
                state.completion().completeExceptionally(failure);
            }
        });
    }

    private void onStageRunning(DAGExecutionState state, QueryStageObservations observations) {
        if (state.durable() != null || !pipelineConfig.enabled() || state.cancelled().get()) {
            return;
        }
        if (atConcurrencyLimit(state)) {
            LOG.debug("event=pipeline_backpressure queryId={} runningCount={}"
                            + " maxConcurrent={}",
                    state.queryId(), state.runningStageCount().get(),
                    pipelineConfig.maxConcurrentStages());
            return;
        }
        requestReadyDownstream(state, observations);
    }

    private void onStageFinished(DAGExecutionState state, QueryStageObservations observations) {
        if (DAGCompletionEvaluator.allStagesFinished(state.dag())) {
            completeQuery(state);
        } else if (!state.cancelled().get()) {
            requestReadyDownstream(state, observations);
        }
    }

    private void requestReadyDownstream(DAGExecutionState state, QueryStageObservations observations) {
        var context = lifecycle.queryContext(state.queryId());
        if (state.durable() == null && context != null && context.writeConfig() == null) {
            downstreamStageScheduler.request(state, observations, () -> scheduleReadyDownstream(state, observations));
        } else {
            scheduleReadyDownstream(state, observations);
        }
    }

    @Override
    public void close() {
        try {
            downstreamStageScheduler.close();
        } finally {
            lateProbeFilters.close();
            deadlines.shutdownNow();
        }
    }

    private void scheduleReadyDownstream(DAGExecutionState state, QueryStageObservations observations) {
        for (var gate : state.buildFilters()) {
            int probeId = gate.plan().probeStageId();
            if (gate.blocksProbe() || !state.dag().edges().getOrDefault(probeId, List.of()).isEmpty()) continue;
            // Released roots can feed the producer/consumer pipeline despite the downstream cap.
            var probe = state.dag().findStage(probeId);
            if (probe.stateMachine().getState() == StageState.PLANNED) {
                scheduleStage(probe, state, observations);
            }
        }
        Set<Integer> activeIds = activeStageIds(state);
        for (Stage downstream : readyDownstream(state.dag(), activeIds)) {
            if (state.cancelled().get() || atConcurrencyLimit(state)) {
                return;
            }
            if (downstream.stateMachine().getState()
                    == StageState.PLANNED) {
                scheduleStage(downstream, state, observations);
            }
        }
        if (!state.completion().isDone() && !state.cancelled().get()
                && DAGCompletionEvaluator.allStagesFinished(state.dag())) {
            completeQuery(state);
        }
    }

    // A fast producer may signal readiness while the initial loop is still placing its
    // siblings. Root issuance belongs to that loop, explicit probe release or stage retry.
    // A downstream callback must never race them for the same Worker grants.
    static List<Stage> readyDownstream(StageDAG dag, Set<Integer> activeIds) {
        return dag.readyStageEntities(activeIds).stream()
                .filter(stage -> !dag.edges().getOrDefault(stage.stageId(), List.of()).isEmpty()).toList();
    }

    private static Set<Integer> activeStageIds(DAGExecutionState state) {
        if (state.durable() == null) {
            return DAGCompletionEvaluator.collectActiveStageIds(state.dag());
        }
        return state.dag().stageEntities().stream()
                .filter(stage -> stage.stateMachine().getState() == StageState.FINISHED)
                .map(Stage::stageId).collect(java.util.stream.Collectors.toSet());
    }

    private boolean atConcurrencyLimit(DAGExecutionState state) {
        return pipelineConfig.maxConcurrentStages() > 0
                && state.runningStageCount().get()
                        >= pipelineConfig.maxConcurrentStages();
    }

    private void scheduleStage(Stage stage, DAGExecutionState state, QueryStageObservations observations) {
        var probeFilter = state.filterForProbe(stage.stageId());
        if (state.cancelled().get() || (probeFilter != null && probeFilter.blocksProbe())
                || !state.dag().admitInputs(stage.stageId())
                || !stage.stateMachine().tryTransitionTo(
                        StageState.SCHEDULING)) {
            return;
        }
        try {
            freezePhysicalInputs(stage, state);
            fireHandlerEvent(stage, state, StageLifecycleHandler::onScheduling);
            int generation = stage.currentGeneration();
            PreparedStage prepared = prepareStage(stage, state, generation, observations);
            boolean allowCapacityDeferral = state.durable() == null
                    && isLiveRelationalRead(lifecycle.queryContext(state.queryId()));
            long started = dispatchTimestamp(observations);
            Supplier<List<PartitionDispatch>> issuance;
            try {
                issuance = leafStageDispatcher.prepareLeafDispatch(prepared.dispatch(), prepared.durablePlan(),
                        allowCapacityDeferral);
            } catch (RuntimeException | Error failure) {
                recordDispatchWork(observations, stage.stageId(), generation, DispatchPhase.SUBMIT_TASKS,
                        started, null, false);
                throw failure;
            }
            issueStage(stage, state, observations, generation, prepared.plan(), issuance, started);
        } catch (LinkageError failure) {
            failStageDispatch(stage, failure, state);
            throw DispatchCanceller.wrapIfNeeded(failure, state.queryId());
        } catch (Exception failure) {
            failStageDispatch(stage, failure, state);
            lifecycle.failQuery(state.queryId(), state.dag());
            throw propagateSchedulingFailure(failure);
        }
    }

    private void issueStage(Stage stage, DAGExecutionState state, QueryStageObservations observations,
            int generation, StageNode plan, Supplier<List<PartitionDispatch>> issuance, long started) {
        List<PartitionDispatch> partitions;
        try {
            partitions = issuance.get();
        } catch (org.pangrova.coordinator.exception.CohortCapacityPendingException pending) {
            try {
                deferStage(stage, state, observations, generation, plan, issuance, started, pending);
            } catch (RuntimeException | Error failure) {
                recordDispatchWork(observations, stage.stageId(), generation, DispatchPhase.SUBMIT_TASKS,
                        started, null, false);
                throw failure;
            }
            return;
        } catch (RuntimeException | Error failure) {
            recordDispatchWork(observations, stage.stageId(), generation, DispatchPhase.SUBMIT_TASKS,
                    started, null, false);
            throw failure;
        }
        recordDispatchWork(observations, stage.stageId(), generation, DispatchPhase.SUBMIT_TASKS,
                started, partitions.size(), true);
        awaitStageDispatch(stage, plan, partitions, state, observations);
    }

    private void deferStage(Stage stage, DAGExecutionState state, QueryStageObservations observations,
            int generation, StageNode plan, Supplier<List<PartitionDispatch>> issuance, long started,
            org.pangrova.coordinator.exception.CohortCapacityPendingException pending) {
        if (!currentScheduling(stage, state, generation)) return;
        downstreamStageScheduler.deferCapacity(state, deadlines,
                () -> currentScheduling(stage, state, generation),
                () -> !pending.awaitingDrain() && !deferredConcurrencyLimit(stage, state), () -> {
                    if (!currentScheduling(stage, state, generation)) return;
                    try {
                        if (pending.awaitingDrain() || deferredConcurrencyLimit(stage, state)) {
                            deferStage(stage, state, observations, generation, plan, issuance, started, pending);
                        } else {
                            issueStage(stage, state, observations, generation, plan, issuance, started);
                        }
                    } catch (RuntimeException | LinkageError failure) {
                        failStageDispatch(stage, failure, state);
                        lifecycle.failQuery(state.queryId(), state.dag());
                        throw failure;
                    }
                });
    }

    private boolean deferredConcurrencyLimit(Stage stage, DAGExecutionState state) {
        // A deferred downstream stage still obeys the configured stage concurrency bound.
        return !state.dag().edges().getOrDefault(stage.stageId(), List.of()).isEmpty() && atConcurrencyLimit(state);
    }

    private boolean currentScheduling(Stage stage, DAGExecutionState state, int generation) {
        return !state.cancelled().get() && !state.completion().isDone()
                && lifecycle.owns(state.queryId(), state.dag()) && stage.currentGeneration() == generation
                && stage.stateMachine().getState() == StageState.SCHEDULING;
    }

    private void freezePhysicalInputs(Stage stage, DAGExecutionState state) {
        var context = lifecycle.queryContext(state.queryId());
        if (stage.hasFrozenShuffleInputs() || (state.durable() == null && !isLiveRelationalRead(context))) return;
        var inputs = state.durable() == null ? adaptiveShuffleInputs.select(stage, state.dag())
                : state.durable().freezeInputRanges(stage, state.dag(),
                        () -> adaptiveShuffleInputs.select(stage, state.dag()));
        stage.freezeShuffleInputs(inputs);
        if (!inputs.consumers().isEmpty()) {
            long splitConsumers = inputs.consumers().stream().filter(consumer -> !consumer.ranges().isEmpty()).count();
            if (splitConsumers == 0) {
                LOG.info("event=shuffle_input_coalesced queryId={} stageId={} sourcePartitions={}"
                                + " consumers={} inputs={}",
                        state.queryId(), stage.stageId(), inputs.originalCount(), inputs.consumers().size(),
                        state.dag().edges().getOrDefault(stage.stageId(), List.of()).size());
            } else {
                LOG.info("event=shuffle_input_skew_split queryId={} stageId={} sourcePartitions={}"
                                + " consumers={} splitConsumers={}",
                        state.queryId(), stage.stageId(), inputs.originalCount(), inputs.consumers().size(),
                        splitConsumers);
            }
        }
    }

    private static boolean isLiveRelationalRead(QueryExecutionScope context) {
        return context != null && context.writeConfig() == null && context.retrievalMerge().isEmpty()
                && context.retrievalArtifacts().isEmpty();
    }

    private static java.util.Optional<org.pangrova.execution.authority.MaterializationScanScope> materializationScan(
            QueryExecutionScope context) {
        return context == null ? java.util.Optional.empty() : context.materializationScan();
    }

    private static boolean scalarRootEligible(boolean outputStage, boolean readOnly, QueryExecutionScope context,
            StageNode plan, boolean noDynamicFilter, boolean noRetrievalHints) {
        return outputStage && readOnly && isLiveRelationalRead(context) && plan.exchangeSources().isEmpty()
                && noDynamicFilter && noRetrievalHints && materializationScan(context).isEmpty()
                && plan.stagePlan().mode() == org.pangrova.planner.enums.StagePlanMode.LIVE_QUERY;
    }

    private PreparedStage prepareStage(Stage stage, DAGExecutionState state, int generation,
            QueryStageObservations observations) {
        if (state.durable() != null) {
            var durablePlan = state.durable().prepareRequestPlan(stage.plan());
            return new PreparedStage(stage.plan(), new LeafStageDispatcher.LeafDispatch(
                    state.execution(), stage.plan(), null, List.of(), null,
                    state.dag(), state.dispatched(), null, false,
                    state.durable().control().planEpoch(stage.stageId()), state.durable(), List.of(), Optional.empty(),
                    Optional.empty()),
                    durablePlan);
        }
        StageNode plan = stage.plan();
        if (stage.retryCount() > 0) {
            state.dispatched().removeIf(record ->
                    record.stageId() == stage.stageId());
        }
        QueryExecutionScope queryContext = lifecycle.queryContext(state.queryId());
        lifecycle.emitStageLineage(state.queryId(), plan, true);
        boolean outputStage = state.dag().findDownstreamEdge(plan.stageId()) == null;
        List<String> visibleColumns = queryContext == null ? List.of() : queryContext.preOptColumnNames();
        var compiled = measureDispatchWork(observations, plan.stageId(), generation, DispatchPhase.SERIALIZE_PLAN,
                () -> state.compilePlan(plan, visibleColumns, queryContext), null);
        if (queryContext != null && !queryContext.retrievalArtifacts().isEmpty()) {
            LOG.info("event=retrieval_stage_hints queryId={} stageId={} hints={}",
                    state.queryId(), plan.stageId(), compiled.retrievalTopKHints().stream()
                            .map(hint -> hint.kind() + ":" + hint.sourceKey()).toList());
        }
        boolean allowsRanges = !outputStage && plan.parallelism() > 1 && isLiveRelationalRead(queryContext)
                && compiled.retrievalTopKHints().isEmpty();
        var fetched = measureDispatchWork(observations, plan.stageId(), generation, DispatchPhase.ENUMERATE_SPLITS,
                () -> stageSplitFetcher.fetch(
                        plan, queryContext == null ? null : queryContext.requireLiveSession(),
                        queryContext == null ? Map.of() : queryContext.snapshotOverrides(),
                        queryContext == null || queryContext.writeConfig() == null
                                ? null : queryContext.writeConfig().writeMode(), state.filterForProbe(plan.stageId()),
                        allowsRanges ? FileGranularity.BYTE_RANGES : FileGranularity.WHOLE_OBJECT,
                        materializationScan(queryContext),
                        remoteShuffle && !outputStage && isLiveRelationalRead(queryContext)
                                && compiled.retrievalTopKHints().isEmpty()
                                ? java.util.Optional.of(state.dag()) : java.util.Optional.empty()),
                result -> result.splits().size());
        List<QuerySplit> splits = fetched.splits();
        long planEpoch = Math.addExact(generation, 1L);
        var probeFilter = state.filterForProbe(plan.stageId());
        if (probeFilter != null) {
            probeFilter.bindProbeGeneration(
                    planEpoch, fetched.acceptsLateFilter() && isLiveRelationalRead(queryContext));
        }
        BoundExecutionPlan boundPlan = measureDispatchWork(
                observations, plan.stageId(), generation, DispatchPhase.VALIDATE_AND_BIND_PLAN, () -> {
                    org.pangrova.execution.split.CanonicalSplitValidator.validateAll(
                            () -> splits.stream().map(QuerySplit::data).iterator(), state.queryId(), plan.stageId());
                    var bound = stagePlanBinder.bind(new DAGStagePlanBinder.Input(
                            compiled, plan, fetched, queryContext, state.session(),
                            state.workerSelector(), outputStage));
                    return nativeReadReceiptPorts.bindNativeIndexResources(state.session().tenantId(), bound);
                }, null);
        fetched.selected().ifPresent(selected -> selected.bindPlan().accept(boundPlan.planBytes()));
        // Only the terminal stage owns the table write. Upstream stages must
        // produce their ExchangeRel shuffle output with a shuffle task binding.
        var writeConfig = queryContext == null
                || state.dag().findDownstreamEdge(plan.stageId()) != null
                ? null : queryContext.writeConfig();
        var synchronousStage = state.synchronousInsert().map(proof ->
                SynchronousInsertStage.capture(proof, state.queryId(), compiled, boundPlan));
        // Exact Native receipts are planned once per stage scheduling, against the
        // final bound plan, and never inside the bounded split-enumeration budget.
        var buildFilter = state.filterForBuild(stage.stageId());
        boolean wholeRoot = scalarRootEligible(outputStage, writeConfig == null, queryContext, plan,
                probeFilter == null && buildFilter == null, compiled.retrievalTopKHints().isEmpty());
        var official = nativeReadPlanner.planOfficial(state.session(), boundPlan, splits, state.workerSelector(),
                wholeRoot);
        if (plan.stagePlan() instanceof org.pangrova.coordinator.indexing.read.OfficialRankedReadPlan.LiveStage
                && official.isEmpty()) {
            throw new IllegalStateException("Private ranked stage requires its original qualified Worker dispatch");
        }
        var scalar = wholeRoot && official.isEmpty()
                ? nativeReadPlanner.tryScalar(state.session(), boundPlan, splits, state.workerSelector())
                : Optional.<NativePartitionReadPlanner.ScalarPlan>empty();
        // Only an independently pinned scalar selection may replace the complete OSS
        // manifest cohort. No ordinary partition can reach planning on that read grant.
        if (scalar.isEmpty()) {
            for (var split : splits) {
                NativePartitionReadPlanner.requireOssMutationOwner(
                        state.queryId(), outputStage, queryContext, split.data());
            }
        }
        List<QuerySplit> plannedSplits = official.map(NativePartitionReadPlanner.OfficialPlan::splits)
                .orElseGet(() -> scalar.map(NativePartitionReadPlanner.ScalarPlan::splits)
                        .orElseGet(() -> writeConfig == null
                                ? nativeReadPlanner.plan(state.session(), boundPlan, splits) : splits));
        Optional<? extends org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.QualifiedIndexReadTarget>
                indexReadWorker = official.isPresent() ? official.map(NativePartitionReadPlanner.OfficialPlan::target)
                        : scalar.map(NativePartitionReadPlanner.ScalarPlan::target);
        if (plannedSplits != splits) {
            // Receipt planning rewrites the wire split, so the canonical admission runs again
            // against exactly what the task will carry.
            org.pangrova.execution.split.CanonicalSplitValidator.validateAll(
                    () -> plannedSplits.stream().map(QuerySplit::data).iterator(),
                    state.queryId(), plan.stageId());
        }
        // The lineage owner joins these revisions to the captured logical sources; the wire split
        // is the only authority for what this stage actually reads. Metadata relations pin one
        // admitted relation identity while their splits may name distinct accepted records.
        var relationRevisions = metadataRelationRevisions(fetched.sources().descriptors());
        for (QuerySplit split : plannedSplits) {
            var data = split.data();
            sourceSnapshots.observe(state.queryId(), data.getSourceId(),
                    data.getConnectorId().isEmpty() ? null : data.getConnectorId(),
                    relationRevisions.getOrDefault(data.getSourceId(), data.getSourceSnapshot()));
        }
        var dispatch = new LeafStageDispatcher.LeafDispatch(
                state.execution(), plan, boundPlan, plannedSplits, state.workerSelector(),
                state.dag(), state.dispatched(), writeConfig,
                !compiled.retrievalTopKHints().isEmpty(),
                planEpoch, null,
                buildFilter == null ? List.of() : buildFilter.buildOrdinals(), synchronousStage,
                indexReadWorker);
        return new PreparedStage(plan, dispatch, null);
    }

    private void awaitStageDispatch(
            Stage stage,
            StageNode plan,
            List<PartitionDispatch> partitions,
            DAGExecutionState state,
            QueryStageObservations observations) {
        int generation = stage.currentGeneration();
        long waitStarted = dispatchTimestamp(observations);
        var acknowledgements = CompletableFuture.allOf(partitions.stream()
                        .map(PartitionDispatch::future)
                        .toArray(CompletableFuture[]::new));
        acknowledgements
                .thenRun(() -> {
                    if (stage.currentGeneration() == generation) {
                        recordDispatchWork(observations, stage.stageId(), generation, DispatchPhase.OBSERVE_COHORT_ACK,
                                waitStarted, partitions.size(), true);
                        finishStageDispatch(stage, plan, partitions, state);
                    }
                })
                .exceptionally(failure -> {
                    if (stage.currentGeneration() == generation && lifecycle.owns(state.queryId(), state.dag())) {
                        if (acknowledgements.isCompletedExceptionally()) {
                            recordDispatchWork(observations, stage.stageId(), generation,
                                    DispatchPhase.OBSERVE_COHORT_ACK, waitStarted, partitions.size(), false);
                        }
                        failStageDispatch(stage, failure, state);
                    }
                    return null;
                });
    }

    /** Records a completed synchronous phase even when its original operation throws. */
    private static <T> T measureDispatchWork(QueryStageObservations observations, int stageId, int generation,
            DispatchPhase phase, Supplier<T> operation, Function<T, Integer> itemCount) {
        if (observations == null) return operation.get();
        long started = observations.elapsedNanos();
        T result;
        try {
            result = operation.get();
        } catch (RuntimeException | Error failure) {
            // Partial work may exist, but no complete result supplies a reliable item count.
            observations.recordDispatchWork(stageId, generation, phase, started, null, false);
            throw failure;
        }
        observations.recordDispatchWork(stageId, generation, phase, started,
                itemCount == null ? null : itemCount.apply(result), true);
        return result;
    }

    private static long dispatchTimestamp(QueryStageObservations observations) {
        return observations == null ? 0 : observations.elapsedNanos();
    }

    private static void recordDispatchWork(QueryStageObservations observations, int stageId, int generation,
            DispatchPhase phase, long start, Integer itemCount, boolean successful) {
        if (observations != null) {
            observations.recordDispatchWork(stageId, generation, phase, start, itemCount, successful);
        }
    }

    private void finishStageDispatch(
            Stage stage,
            StageNode plan,
            List<PartitionDispatch> partitions,
            DAGExecutionState state) {
        if (state.cancelled().get() || !lifecycle.owns(state.queryId(), state.dag())) return;
        leafStageDispatcher.populateDispatchRecords(
                partitions, stage, state.dispatched(), state.results());
        if (partitions.stream().anyMatch(partition -> partition.winner() == null
                && partition.request().taskRequest().getTaskKind()
                == org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE)) {
            stage.markWriteAttempt();
        }
        if (state.durable() == null && "OUTPUT".equals(plan.taskType())) {
            if (partitions.size() != 1) {
                throw new IllegalStateException(
                        "OUTPUT stage requires a single result endpoint; stageId="
                                + stage.stageId() + " partitions=" + partitions.size());
            }
            var acknowledged = state.results().get(stage.stageId());
            if (acknowledged.resultEndpoint() != null) stage.markClientResultPublished();
            state.resultReadySink().accept(acknowledged);
        }
        leafStageDispatcher.registerCohort(partitions, stage);
        stage.stateMachine().tryTransitionTo(StageState.RUNNING);
        leafStageDispatcher.registerTasks(partitions, stage, state.execution());
        leafStageDispatcher.restoreWinners(partitions, stage);
        lifecycle.emitStageLineage(state.queryId(), plan, false);
        if (!state.completion().isDone() && !state.cancelled().get()
                && DAGCompletionEvaluator.allStagesFinished(state.dag())) {
            completeQuery(state);
        }
    }

    private void failStageDispatch(
            Stage stage, Throwable failure, DAGExecutionState state) {
        Throwable cause = failure instanceof java.util.concurrent.CompletionException
                && failure.getCause() != null ? failure.getCause() : failure;
        state.dispatchFailures().put(stage.stageId(), cause);
        if (!stage.stateMachine().tryTransitionTo(StageState.FAILED)) {
            state.dispatchFailures().remove(stage.stageId(), cause);
            // A concurrent cancellation or terminal report already settled this stage.
            // Do not replace that outcome with a late dispatch callback.
        }
    }

    private void onStageFailed(
            Stage failed, DAGExecutionState state, Throwable dispatchFailure) {
        lifecycle.failStage(
                failed, state.dag(), state.dispatched(),
                state.completion(), state.queryId(), dispatchFailure);
    }

    private void completeQuery(DAGExecutionState state) {
        if (state.durable() != null) {
            lifecycle.completeDurable(state.queryId(), state.dag(), state.completion());
            return;
        }
        lifecycle.completeQuery(
                state.queryId(),
                state.results(), state.dag(), state.completion(), state.dispatched());
    }

    private static RuntimeException propagateSchedulingFailure(Exception failure) {
        return failure instanceof RuntimeException runtime ? runtime
                : new RuntimeException(
                        "Stage scheduling failed: " + failure.getMessage(), failure);
    }

    @Override
    public boolean ownsQueryCompletion(String queryId) {
        return lifecycle.ownsQueryCompletion(queryId);
    }

    /** Returns whether every tracked stage for the query has finished. */
    @Override
    public boolean isQueryComplete(String queryId) {
        return lifecycle.isQueryComplete(queryId);
    }

    /** Completes deferred query finalization when the DAG reaches a terminal outcome. */
    @Override
    public void onQueryTerminal(String queryId, java.util.function.Consumer<Boolean> listener) {
        lifecycle.onQueryTerminal(queryId, listener);
    }

    @Override
    public void onTaskRunning(String queryId, String taskId, int stageId) {
        var state = lifecycle.liveExecution(queryId);
        if (state == null) return;
        var gate = state.filterForProbe(stageId);
        if (gate != null) lateProbeFilters.offer(state, gate, taskId);
    }

    /** Routes a worker terminal task report to its owning stage. */
    @Override
    public void onTaskTerminal(
            String queryId, String taskId, String state, QueryFailure error) {
        lifecycle.onTaskTerminal(queryId, taskId, state, error);
    }

    @Override
    public void onSuccessfulTaskTerminal(String queryId, String logicalTaskId, SuccessfulAttempt attempt,
            Map<Integer, List<BuildKeyRange>> ranges) {
        lifecycle.onSuccessfulTaskTerminal(queryId, logicalTaskId, attempt, ranges);
    }

    /** Removes all per-query dispatch state. */
    public void cancelDurable(String executionId) {
        durableControl.cancel(executionId);
    }

    /** Ends logical dispatch and finalization without retiring physical attempt ownership. */
    public void cancelLiveDispatch(String queryId) {
        lifecycle.cancelLiveDispatch(queryId);
    }

    /** Removes all per-query dispatch state. */
    public void clearQuery(String queryId) {
        lifecycle.clearQuery(queryId);
    }

    /** Immutable dispatch metadata retained for an assigned task. */
    record PartitionDispatch(
            CompletableFuture<DispatchResult> future,
            int workerHttpPort,
            int workerTransportPort,
            String workerId,
            org.pangrova.protocol.rest.task.SubmitTaskRequest request,
            org.pangrova.protocol.v2.TaskReport winner) {}

    private record PreparedStage(
            StageNode plan, LeafStageDispatcher.LeafDispatch dispatch, StageRequestPlan durablePlan) {}

    /** Metadata relations pin one admitted relation identity; their splits may name distinct records. */
    static Map<String, String> metadataRelationRevisions(List<SplitSourceDescriptor> descriptors) {
        var revisions = new java.util.HashMap<String, String>();
        for (var descriptor : descriptors) {
            descriptor.readBinding().ifPresent(binding -> {
                if (binding.state() == ReadSnapshotState.METADATA) {
                    revisions.put(descriptor.qualifiedName(), binding.sourceIdentity());
                }
            });
        }
        return revisions;
    }

}
