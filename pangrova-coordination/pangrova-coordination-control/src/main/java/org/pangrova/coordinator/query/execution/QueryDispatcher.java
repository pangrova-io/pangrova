package org.pangrova.coordinator.query.execution;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import java.util.Optional;
import java.util.function.Predicate;
import org.pangrova.query.api.write.WriteAuthorityResolver;

import org.pangrova.planner.analysis.AuthorizedRelation;

import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;
import java.util.ArrayList;
import java.util.List;

import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.audit.QueryLineageCapture;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.query.execution.dispatch.dag.DAGDispatchContext;
import org.pangrova.coordinator.query.execution.dispatch.dag.DAGDispatchEngine;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.RetainedQueryRecoveryPlanner;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal;
import org.pangrova.query.runtime.QueryManager.OrdinaryQueryRetry;
import org.pangrova.shuffle.api.coordinator.RecoverableShuffleControl;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.DAGCompletionEvaluator;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.query.lifecycle.QueryDispatchOutcome;

import org.pangrova.coordinator.scheduler.placement.DefaultWorkerSelector;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.query.execution.dispatch.dag.PipelineConfig;
import org.pangrova.scheduler.api.resource.SpillBudget;
import org.pangrova.persistence.query.api.lifecycle.ShuffleCleanupIntentStore;
import org.pangrova.coordinator.query.execution.security.SecurityPolicyApplier;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.task.TaskCancelRetrier;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.observability.tracing.QueryTracer;
import org.pangrova.observability.api.tracing.TracingProvider;
import org.pangrova.shuffle.api.ShuffleCleanupRecovery;
import org.pangrova.shuffle.api.ShuffleLifecycleManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

/**
 * Orchestrates the query execution pipeline via a phase-based architecture.
 * Pipeline: StatementDispatch → Compilation → CacheLookup → DistributedDispatch.
 *
 * <p>This class is a thin facade that delegates to:</p>
 * <ul>
 *   <li>{@link QueryPipelineExecutor} — pipeline execution and DML compilation</li>
 *   <li>{@link QuerySchedulingEngine} — dispatch to workers and DAG execution</li>
 * </ul>
 *
 * <p>Ownership tracking and query cleanup are delegated to
 * {@link QueryOwnershipTracker}.</p>
 *
 * <p>Concurrency strategy: this class is shared across concurrent query
 * submissions. All mutable state uses thread-safe constructs.</p>
 */
@org.pangrova.common.concurrency.ThreadSafe
public class QueryDispatcher implements org.pangrova.query.lifecycle.QueryExecutionPort {

    private static final Logger LOG = LoggerFactory.getLogger(QueryDispatcher.class);
    private static final long DEFAULT_DAG_DISPATCH_TIMEOUT_MS = 300_000L;

    private final QueryPipelineExecutor pipelineExecutor;
    private final QuerySchedulingEngine schedulingEngine;
    private final QueryOwnershipTracker ownershipTracker;
    private final QueryLineageCapture lineageCapture;
    private final CoordinatorTaskTracker taskTracker;
    private final TaskDispatcher dispatcher;
    private final TaskCancelRetrier cancelRetrier;
    private final DefaultWorkerSelector workerSelector;
    private final WriteAuthorityResolver writeAuthorityResolver;
    private final ShuffleLifecycleManager shuffleLifecycleManager;
    private volatile java.util.concurrent.Executor realtimeCreateCompletionExecutor;
    private final org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts nativeReadReceipts;

    public QueryDispatcher(QueryDispatcherContext deps,
                           StatementDispatcher preBuiltDispatcher) {
        this(deps, preBuiltDispatcher, null);
    }

    /** Assembles the shared query execution pipeline with optional tracing. */
    public QueryDispatcher(QueryDispatcherContext deps,
                           StatementDispatcher preBuiltDispatcher,
                           TracingProvider tracingProvider) {
        this(deps, preBuiltDispatcher, tracingProvider, null);
    }

    /**
     * Fixes current write authority for this dispatcher lifetime. A missing resolver
     * leaves reads available but rejects every write before connector allocation.
     */
    public QueryDispatcher(QueryDispatcherContext deps,
                           StatementDispatcher preBuiltDispatcher,
                           TracingProvider tracingProvider,
                           WriteAuthorityResolver writeAuthorityResolver) {
        this(deps, preBuiltDispatcher, tracingProvider, writeAuthorityResolver, java.util.Optional.empty());
    }

    /** Explicit original-SDK deployment is independent of the ordinary connector write path. */
    public QueryDispatcher(QueryDispatcherContext deps, StatementDispatcher preBuiltDispatcher,
            TracingProvider tracingProvider, WriteAuthorityResolver writeAuthorityResolver,
            java.util.Optional<org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime> originalSdkWrites) {
        checkNotNull(deps, "deps must not be null");

        this.lineageCapture = new QueryLineageCapture();
        this.taskTracker = deps.taskTracker();
        this.dispatcher = deps.dispatcher();
        this.shuffleLifecycleManager = deps.shuffleLifecycleManager();
        this.nativeReadReceipts = deps.nativeReadReceiptPorts();

        var securityApplier = createSecurityApplier(deps);
        var queryTracer = tracingProvider != null
                ? new QueryTracer(tracingProvider) : null;
        this.workerSelector = createWorkerSelector(deps);
        this.writeAuthorityResolver = writeAuthorityResolver;
        this.cancelRetrier = new TaskCancelRetrier(dispatcher, taskTracker);
        var dagEngine = createDagEngine(deps, lineageCapture, cancelRetrier::cancelWithRetry);
        long dagDispatchTimeoutMs = deps.taskTimeoutSeconds() > 0
                ? deps.taskTimeoutSeconds() * 1000L : DEFAULT_DAG_DISPATCH_TIMEOUT_MS;

        this.schedulingEngine = new QuerySchedulingEngine(
                new QuerySchedulingEngine.SchedulingDependencies(
                        dagEngine, this.workerSelector,
                        deps.workerManager(), deps.taskTracker(),
                        deps.catalogRegistry(),
                        deps.indexAwareSplitFetcher(),
                        dagDispatchTimeoutMs), writeAuthorityResolver, originalSdkWrites);

        this.pipelineExecutor = new QueryPipelineExecutor(
                securityApplier, preBuiltDispatcher,
                queryTracer, lineageCapture,
                schedulingEngine, deps.catalogRegistry(), deps.nativeReadReceiptPorts());

        this.ownershipTracker = new QueryOwnershipTracker(
                deps.taskTracker(), deps.workerManager(),
                deps.catalogRegistry(), cancelRetrier::cancelWithRetry);
        this.ownershipTracker.initFromContext(
                deps.haService(), deps.coordinatorId());
    }

    // ── Public API ──

    /** Synchronous callers await the same execution used by asynchronous submission. */
    public DispatchResult execute(QueryStateMachine sm, String sql, QuerySession session) {
        return DAGCompletionEvaluator.awaitResult(executeAsync(sm, sql, session), session.queryId(),
                () -> cancelDispatchedTasks(session.queryId()));
    }

    /** Retains the admitted operation through planning and final execution callbacks. */
    public CompletionStage<DispatchResult> executeAsync(
            QueryStateMachine sm, String sql, QuerySession session) {
        checkNotNull(sm, "state machine must not be null");
        checkNotNull(sql, "sql must not be null");
        checkNotNull(session, "session must not be null");
        var authorizedSession = bindConnectorAuthority(sm, session);
        return trackExecution(session.queryId(), () -> pipelineExecutor.doExecute(sm, sql, authorizedSession));
    }

    private <T> CompletionStage<T> trackExecution(String queryId, Supplier<CompletionStage<T>> start) {
        var operation = taskTracker.enterQueryOperation(queryId);
        try {
            return start.get().whenComplete((result, failure) ->
                    ResourceCloser.closeAll(failure, operation::close));
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, operation::close);
            throw failure;
        }
    }

    /** Rechecks an authenticated original read without starting query execution. */
    public Optional<RetainedQueryRecoveryPlanner.Prepared> prepareRecoveredOrdinaryOutput(
            ExecutionAnchor claim, OrdinaryQueryRetry retry, LiveReadCheckpointJournal journal,
            CatalogRegistry catalogs, RecoverableShuffleControl provider) throws java.io.IOException {
        var live = ownershipTracker.liveLocalRecoveryClaim(claim);
        if (live.isEmpty()) return Optional.empty();
        return RetainedQueryRecoveryPlanner.prepare(live.orElseThrow(), retry, journal, catalogs, provider,
                frozen -> pipelineExecutor.recompileRetainedQuery(retry.sql(), retry.session(), frozen),
                compiled -> schedulingEngine.ordinaryFragments(compiled.session(), compiled.compiledPlan(),
                        compiled.compiler(), workerSelector.activeWorkerCount()));
    }

    /** Rechecks the original authenticated result after a verified same-owner compute publication. */
    @org.pangrova.common.api.annotation.Internal
    public Optional<RetainedQueryRecoveryPlanner.Prepared> prepareResultAfterRecoveredCompute(
            ExecutionAnchor claim, OrdinaryQueryRetry retry, LiveReadCheckpointJournal journal,
            CatalogRegistry catalogs, RecoverableShuffleControl provider,
            org.pangrova.shuffle.api.ShuffleCommitReceipt computeReceipt) throws java.io.IOException {
        java.util.Objects.requireNonNull(computeReceipt, "original compute receipt");
        var live = ownershipTracker.liveLocalRecoveryClaim(claim);
        if (live.isEmpty()) return Optional.empty();
        return RetainedQueryRecoveryPlanner.prepareResult(live.orElseThrow(), retry, journal, catalogs, provider,
                frozen -> pipelineExecutor.recompileRetainedQuery(retry.sql(), retry.session(), frozen),
                compiled -> schedulingEngine.ordinaryFragments(compiled.session(), compiled.compiledPlan(),
                        compiled.compiler(), workerSelector.activeWorkerCount()), computeReceipt);
    }

    /** Only independently qualified deployments may prepare the original still-unissued COMPUTE. */
    @org.pangrova.common.api.annotation.Internal
    public Optional<RetainedQueryRecoveryPlanner.PreparedAdaptive> prepareRecoveredAdaptiveCompute(
            ExecutionAnchor claim, OrdinaryQueryRetry retry, LiveReadCheckpointJournal journal,
            CatalogRegistry catalogs, RecoverableShuffleControl provider) throws java.io.IOException {
        var live = ownershipTracker.liveLocalRecoveryClaim(claim);
        if (live.isEmpty()) {
            return Optional.empty();
        }
        return RetainedQueryRecoveryPlanner.prepareAdaptive(live.orElseThrow(), retry, journal, catalogs, provider,
                frozen -> pipelineExecutor.recompileRetainedQuery(retry.sql(), retry.session(), frozen),
                compiled -> schedulingEngine.ordinaryFragments(compiled.session(), compiled.compiledPlan(),
                        compiled.compiler(), workerSelector.activeWorkerCount()));
    }

    /** The registered original query owns this single result; the commit callback precedes all Worker sends. */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<DispatchResult> continueOriginalResult(QueryStateMachine state,
            RetainedQueryRecoveryPlanner.Prepared prepared,
            Predicate<org.pangrova.coordinator.worker.WorkerInfo> placement, Runnable onCommitted,
            java.util.function.Consumer<org.pangrova.common.client.result.ResultEndpoint> resultReady) {
        var grant = state.journalGrant();
        if (grant == null || !grant.executionId().equals(prepared.issuance().execution().executionId())
                || !state.hasConnectorAuthority() || !prepared.issuance().ownsExecution(grant)
                || ownershipTracker.liveLocalRecoveryClaim(grant).isEmpty()) {
            throw new IllegalStateException("Original result requires the tracked Coordinator recovery claim");
        }
        return trackExecution(grant.executionId(),
                () -> schedulingEngine.continueOriginalResult(prepared, placement, onCommitted, resultReady));
    }

    /** Runs the retained compute with the current original query operation held through finalization. */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<org.pangrova.shuffle.api.ShuffleCommitReceipt> continueOriginalCompute(
            QueryStateMachine state, RetainedQueryRecoveryPlanner.PreparedAdaptive prepared,
            RecoverableShuffleControl provider, Predicate<org.pangrova.coordinator.worker.WorkerInfo> placement,
            Runnable onCommitted) {
        var grant = state.journalGrant();
        if (grant == null || !state.hasConnectorAuthority() || !prepared.ownsExecution(grant)
                || ownershipTracker.liveLocalRecoveryClaim(grant).isEmpty()) {
            throw new IllegalStateException(
                    "Original adaptive compute requires the tracked Coordinator recovery claim");
        }
        return trackExecution(grant.executionId(), () -> {
            RetainedQueryRecoveryPlanner.RegisteredAdaptiveCompute registered;
            try {
                registered = prepared.register(provider);
            } catch (java.io.IOException failure) {
                throw new java.io.UncheckedIOException("Cannot bind original adaptive compute", failure);
            }
            try {
                return schedulingEngine.continueOriginalCompute(prepared, registered, placement, onCommitted);
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeAll(failure, registered::close);
                throw failure;
            }
        });
    }

    /** Authorizes the selected source and derives the CTAS schema before any target is created. */
    public org.pangrova.planner.analysis.PlannedQuery compileCtasSource(String sql, QuerySession session) {
        return pipelineExecutor.compileCtasSource(sql, session);
    }

    /** Compiles a protected read relation using this dispatcher's current query authority. */
    public AuthorizedRelation compileAuthorizedRelation(String sql, QuerySession session) {
        checkNotNull(sql, "sql must not be null");
        return pipelineExecutor.compileAuthorizedRelation(sql, session);
    }

    /** The same protected compiler, optionally restricted to a complete private selected vector. */
    public AuthorizedRelation compileAuthorizedRelation(String sql, QuerySession session,
            java.util.Map<org.pangrova.connector.api.metadata.table.QualifiedTableName,
                    org.pangrova.connector.api.metadata.table.ConnectorReadSelection> selections,
            java.util.Map<org.pangrova.connector.api.metadata.table.QualifiedTableName,
                    org.pangrova.connector.api.metadata.SourceCatalogDeployment> metadataOnlyDeployments) {
        if (selections.isEmpty() && !metadataOnlyDeployments.isEmpty()) {
            throw new IllegalArgumentException("Exact metadata-only source requires selected physical sources");
        }
        return selections.isEmpty() ? compileAuthorizedRelation(sql, session)
                : compileSelectedAuthorizedRelation(sql, session, selections, metadataOnlyDeployments);
    }

    /** Read-only compilation for one authenticated retained event Dataset declaration. */
    public org.pangrova.planner.analysis.AuthorizedRelation compileAuthorizedEventHistory(
            String sql, QuerySession actor, org.pangrova.connector.api.metadata.table.QualifiedTableName name,
            org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RealtimeHistoryBase base) {
        return pipelineExecutor.compileEventHistory(sql, actor, name, base);
    }

    /**
     * Compiles one export source with the exact retrieval intents frozen by the same planner.
     * Plain/exact sources carry no retrieval intent and remain unchanged.
     */
    public AuthorizedSourceCompilation compileAuthorizedExportSource(String sql, QuerySession session,
            java.util.Map<org.pangrova.connector.api.metadata.table.QualifiedTableName,
                    org.pangrova.connector.api.metadata.table.ConnectorReadSelection> selections,
            java.util.Map<org.pangrova.connector.api.metadata.table.QualifiedTableName,
                    org.pangrova.connector.api.metadata.SourceCatalogDeployment> metadataOnlyDeployments) {
        checkNotNull(sql, "sql must not be null");
        if (selections.isEmpty() && !metadataOnlyDeployments.isEmpty()) {
            throw new IllegalArgumentException("Exact metadata-only source requires selected physical sources");
        }
        return pipelineExecutor.compileExportSource(sql, session,
                selections == null ? java.util.Map.of() : selections,
                metadataOnlyDeployments == null ? java.util.Map.of() : metadataOnlyDeployments);
    }

    /** Internal retained-source compilation; no public dispatch admission is created. */
    public AuthorizedRelation compileSelectedAuthorizedRelation(String sql, QuerySession session,
            java.util.Map<org.pangrova.connector.api.metadata.table.QualifiedTableName,
                    org.pangrova.connector.api.metadata.table.ConnectorReadSelection> selections,
            java.util.Map<org.pangrova.connector.api.metadata.table.QualifiedTableName,
                    org.pangrova.connector.api.metadata.SourceCatalogDeployment> metadataOnlyDeployments) {
        return pipelineExecutor.compileSelectedAuthorizedRelation(checkNotNull(sql, "sql must not be null"),
                session, selections, metadataOnlyDeployments);
    }

    /** Compiles and dispatches a private ranked read under the original query journal owner. */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<QueryDispatchOutcome> startOfficialRankedRead(QueryStateMachine state,
            String sql, QuerySession session, org.pangrova.connector.api.metadata.table.QualifiedTableName table,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selected,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot accepted,
            org.pangrova.protocol.v2.LanceOfficialIndexReadIntent intent) {
        if (!state.hasJournalOwnership() || state.journalGrant() == null
                || !state.journalGrant().executionId().equals(session.queryId())) {
            throw new IllegalStateException("Private ranked read requires the original admitted query");
        }
        var authorized = bindConnectorAuthority(state, session);
        if (!state.tryTransition(org.pangrova.query.api.enums.QueryState.PLANNING)) {
            return java.util.concurrent.CompletableFuture.completedFuture(QueryDispatchOutcome.none());
        }
        return trackExecution(session.queryId(), () -> {
            var compiled = pipelineExecutor.prepareOfficialRankedRead(
                    sql, authorized, table, selected, accepted, intent);
            lineageCapture.captureDeclaredColumnNames(session.queryId(), compiled.stage().queryOutputColumns());
            return schedulingEngine.startOfficialRankedRead(state, authorized, compiled);
        }).thenApply(ignored -> dispatchOutcome(state));
    }

    /** Compiles and schedules a parsed DML statement under the admitted authority. */
    public CompletionStage<DispatchResult> startDmlStatement(
            QueryStateMachine sm, org.pangrova.parser.api.ast.Statement stmt, QuerySession session) {
        var authorizedSession = bindConnectorAuthority(sm, session);
        return trackExecution(session.queryId(), () -> pipelineExecutor.startDmlStatement(sm, stmt, authorizedSession));
    }

    /** Actual original CREATE provenance is not accepted on the ordinary DML route. */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<DispatchResult> startRealtimeCreate(QueryStateMachine state, QuerySession session,
            org.pangrova.coordinator.query.statement.OriginalRealtimeEventCreate admission) {
        var authorized = bindConnectorAuthority(state, session);
        admission.requireOwner(authorized);
        var completionExecutor = java.util.Objects.requireNonNull(realtimeCreateCompletionExecutor,
                "Original realtime CREATE requires the bounded query executor");
        return trackExecution(session.queryId(),
                () -> pipelineExecutor.startRealtimeCreate(state, authorized, admission))
                .thenCompose(result -> schedulingEngine.awaitRealtimeInitialWriteDrain(
                        state, authorized, admission, result, completionExecutor));
    }

    /** Reuses the existing original bounded query executor for realtime control work after the actual drain. */
    @org.pangrova.common.api.annotation.Internal
    public void setRealtimeCreateCompletionExecutor(java.util.concurrent.Executor executor) {
        realtimeCreateCompletionExecutor = java.util.Objects.requireNonNull(executor);
    }

    /** Rejects pending and future private control continuations before closing their shared executor. */
    @org.pangrova.common.api.annotation.Internal
    public void stopRealtimeCreateCompletions() {
        taskTracker.closeRealtimeInitialWrites();
    }

    /** Internal CTAS entry only; the ordinary client DML route has no admission argument. */
    public CompletionStage<DispatchResult> startMaterializationInsert(QueryStateMachine sm,
            org.pangrova.parser.api.ast.Statement stmt, QuerySession session,
            org.pangrova.coordinator.query.execution.dispatch.MaterializationInsertAdmission admission) {
        if (!session.internalMaterializationExecution()) {
            throw new IllegalArgumentException("Materialization INSERT requires the kernel-owned session");
        }
        var authorized = bindConnectorAuthority(sm, session);
        return trackExecution(session.queryId(), () -> pipelineExecutor.startDmlStatement(sm, stmt, authorized,
                java.util.Optional.of(admission)));
    }

    /** Explicit private original-input write; ordinary SQL dispatch cannot create its admission. */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<QueryDispatchOutcome> startOriginalInputInsert(QueryStateMachine sm,
            org.pangrova.parser.api.ast.Statement statement, QuerySession session,
            org.pangrova.coordinator.query.execution.dispatch.OriginalInputInsertAdmission admission) {
        if (!sm.tryTransition(org.pangrova.query.api.enums.QueryState.PLANNING)) {
            return java.util.concurrent.CompletableFuture.completedFuture(dispatchOutcome(sm));
        }
        var authorized = bindConnectorAuthority(sm, session);
        return trackExecution(session.queryId(),
                () -> pipelineExecutor.startOriginalInputInsert(sm, statement, authorized, admission))
                .thenApply(ignored -> dispatchOutcome(sm));
    }

    /** Private host only. Reauthorize the FILE read under the same admitted INSERT. */
    @org.pangrova.common.api.annotation.Internal
    public CompletionStage<QueryDispatchOutcome> startRetainedFileInsert(QueryStateMachine sm,
            org.pangrova.parser.api.ast.Statement statement, QuerySession session,
            org.pangrova.coordinator.query.execution.dispatch.OriginalInputInsertAdmission admission,
            java.util.function.Function<QuerySession,
                    org.pangrova.coordinator.query.execution.dispatch.RetainedStageFileInsert> select) {
        if (!sm.tryTransition(org.pangrova.query.api.enums.QueryState.PLANNING)) {
            return java.util.concurrent.CompletableFuture.completedFuture(dispatchOutcome(sm));
        }
        var authorized = bindConnectorAuthority(sm, session);
        return trackExecution(session.queryId(), () ->
                pipelineExecutor.startOriginalInputInsert(sm, statement, authorized, admission,
                        Optional.of(select.apply(authorized))))
                .thenApply(ignored -> dispatchOutcome(sm));
    }

    /** Releases the lineage ledger of a query whose terminal audit fact was emitted. */
    public void releaseLineage(String queryId) {
        lineageCapture.releaseLineage(queryId);
    }

    /** Attaches the source revisions the dispatched splits pinned to the lineage captured for this query. */
    public org.pangrova.query.api.lineage.QueryLineageMetadata lineageWithObservedSnapshots(
            String queryId, org.pangrova.query.api.lineage.QueryLineageMetadata metadata) {
        return lineageCapture.withObservedSnapshots(queryId, metadata);
    }

    private QuerySession bindConnectorAuthority(QueryStateMachine state,
            QuerySession session) {
        var authority = bindConnectorAuthority(state, session.queryId());
        return session.withQueryAuthority(authority);
    }

    /** Registers the exact public state-bound lifetime before planning can perform connector I/O. */
    public org.pangrova.connector.api.metadata.ConnectorMetadataScope bindConnectorAuthority(
            QueryStateMachine state, String queryId) {
        var issued = taskTracker.openQueryIssuance(queryId);
        try {
            var authority = state.bindConnectorAuthority(issued);
            ownershipTracker.registerConnectorAuthority(authority);
            return authority;
        } catch (RuntimeException | Error failure) {
            try {
                if (taskTracker.tryClaimQueryCleanup(queryId)) {
                    taskTracker.retireQueryIssuance(queryId);
                }
            } catch (RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    public List<String> removeColumnNames(String queryId) {
        return lineageCapture.removeColumnNames(queryId);
    }

    public void setOwnershipTracking(
            org.pangrova.coordinator.coordination
                    .HighAvailabilityCoordinationService haService,
            String coordinatorId) {
        ownershipTracker.setOwnershipTracking(haService, coordinatorId);
    }

    @FunctionalInterface
    public interface PhysicalIndexLookup {
        java.util.List<org.pangrova.indexing.api.descriptor.IndexDescriptor> candidates(String queryId,String tenant,
                String principal,String table,String column,java.util.List<org.pangrova.planner.analysis.SplitSourceDescriptor> sources,
                java.util.Map<String,Long> snapshots);
    }
    public void installPhysicalIndexLookup(PhysicalIndexLookup lookup){schedulingEngine.installPhysicalIndexLookup(lookup);}

    public void setWriteCommitTracker(
            org.pangrova.coordinator.query.task.write
                    .NativeWriteCommitTracker tracker) {
        schedulingEngine.setWriteCommitTracker(tracker);
    }

    /**
     * Injects self-intelligence components into the query pipeline for
     * workload analysis.
     */
    public void setSelfIntelligence(
            org.pangrova.planner.advisor.QueryPatternRecorder patternRecorder) {
        if (patternRecorder != null) {
            pipelineExecutor.setPatternRecorder(patternRecorder);
        }
    }

    public DAGDispatchEngine dagEngine() {
        return schedulingEngine.dagEngine();
    }

    public Ownership acquireQueryOwnership(String queryId, String tenantId) {
        return ownershipTracker.acquireQueryOwnership(queryId, tenantId);
    }

    @Override
    public Ownership acquireLimitedQueryOwnership(String queryId, String tenantId, int maxConcurrentQueries) {
        return ownershipTracker.acquireQueryOwnership(queryId, tenantId,
                java.util.OptionalInt.of(maxConcurrentQueries));
    }

    @Override
    public Ownership acquireQualityRead(String queryId, String tenantId, ExecutionAnchor parent) {
        return ownershipTracker.acquireQualityRead(queryId, tenantId, parent);
    }

    @Override
    public void releaseQueryOwnership(String queryId) {
        ownershipTracker.releaseQueryOwnership(queryId);
    }

    @Override
    public boolean releaseIssuedQueryOwnership(org.pangrova.execution.api.ownership.ExecutionAnchor anchor,
            Optional<Predicate<ExecutionAnchor>> durableRetirement) {
        return ownershipTracker.releaseIssuedQueryOwnership(anchor, durableRetirement);
    }

    @Override
    public boolean isQueryRetired(String queryId) {
        return ownershipTracker.isQueryRetired(queryId);
    }

    public org.pangrova.connector.api.query.ConnectorQueryAuthority openQueryIssuance(String queryId) {
        return taskTracker.openQueryIssuance(queryId);
    }

    public org.pangrova.query.api.lifecycle.QueryOperation enterQueryOperation(String queryId) {
        return taskTracker.enterQueryOperation(queryId);
    }

    public org.pangrova.query.api.lifecycle.QueryOperation enterQueryMetadataOperation(String queryId) {
        return taskTracker.enterQueryMetadataOperation(queryId);
    }

    public void retireQueryIssuance(String queryId) { taskTracker.retireQueryIssuance(queryId); }

    public void addQueryDrainProgressListener(java.util.function.Consumer<String> listener) {
        taskTracker.addQueryDrainProgressListener(listener);
    }

    @Override
    public boolean tryCleanupQuery(String queryId,
            org.pangrova.execution.api.ownership.ExecutionAnchor originalGrant) {
        if (!ownershipTracker.tryCleanupQuery(queryId, originalGrant)) return false;
        schedulingEngine.dagEngine().clearQuery(queryId);
        return true;
    }

    /** Cleans the actual local creation scope without touching foreign execution ownership. */
    @Override
    public boolean tryCleanupUnadmittedQuery(String queryId) {
        if (!ownershipTracker.tryCleanupLocalQuery(queryId)) return false;
        schedulingEngine.dagEngine().clearQuery(queryId);
        return true;
    }

    /** Wires the one durable remote Shuffle cleanup path. */
    public void setShuffleCleanupIntents(ShuffleCleanupIntentStore intents) {
        ownershipTracker.setShuffleCleanup(intents, requireShuffleCleanupRecovery());
    }

    /** Retries a persisted terminal Shuffle cleanup after Coordinator restart. */
    public void recoverShuffleCleanup(String queryId, org.pangrova.shuffle.api.ShuffleExecutionOwner owner) {
        requireShuffleCleanupRecovery().recoverCleanupShuffle(queryId, owner);
    }

    private ShuffleCleanupRecovery requireShuffleCleanupRecovery() {
        if (shuffleLifecycleManager instanceof ShuffleCleanupRecovery recovery) {
            return recovery;
        }
        throw new IllegalStateException("Shuffle provider does not support durable cleanup recovery");
    }

    @Override
    public void cancelDispatchedTasks(String queryId) {
        org.pangrova.common.lifecycle.ResourceCloser.closeAll(null,
                () -> ownershipTracker.cancelDispatchedTasks(queryId),
                () -> pipelineExecutor.discardControlResult(queryId),
                () -> schedulingEngine.dagEngine().cancelLiveDispatch(queryId));
    }

    @Override
    public QueryDispatchOutcome dispatch(QueryStateMachine sm, String sql, QuerySession session) {
        execute(sm, sql, session);
        return dispatchOutcome(sm);
    }

    @Override
    public CompletionStage<QueryDispatchOutcome> dispatchAsync(
            QueryStateMachine sm, String sql, QuerySession session) {
        return executeAsync(sm, sql, session).thenApply(ignored -> dispatchOutcome(sm));
    }

    private static QueryDispatchOutcome dispatchOutcome(QueryStateMachine state) {
        var status = state.status();
        return new QueryDispatchOutcome(status.disposition(), status.endpoint());
    }

    @Override
    public void retryPendingCancels() {
        cancelRetrier.retryPendingCancels();
    }

    /** Issue an exact task cancellation through the single query-owned retry queue. */
    public void cancelExactTask(String queryId, String taskId, String workerHost, int httpPort) {
        cancelRetrier.cancelWithRetry(queryId, taskId, workerHost, httpPort);
    }

    /** Enqueue release of the original acknowledged direct read; the regular scheduler drains it. */
    public void requestDirectReadRelease(SubmitTaskRequest request, WorkerInfo worker) {
        cancelRetrier.requestDirectReadRelease(request, worker);
    }

    // ── Construction factory methods ──

    private static SecurityPolicyApplier createSecurityApplier(
            QueryDispatcherContext deps) {
        return new SecurityPolicyApplier(
                deps.compiler(), deps.accessControlEnforcer(),
                deps.columnMaskApplier(), deps.rowFilterApplier());
    }

    /** Returns the exact Worker placement strategy used by dispatched tasks. */
    public WorkerSelector workerSelector() { return workerSelector; }

    /** Returns the dispatcher used for task transport. */
    public TaskDispatcher taskDispatcher() { return dispatcher; }

    /** Require the same untransformed SELECT as an original retained media write source. */
    public void authorizeBlobRead(QuerySession session,
            org.pangrova.connector.api.metadata.table.QualifiedTableName table,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selected, long version, String column) {
        pipelineExecutor.authorizeBlobRead(session, table, selected, version, column);
    }

    /** Rechecks the signed session's untransformed SELECT for the original managed FILE column and snapshot. */
    @org.pangrova.common.api.annotation.Internal
    public void authorizeRetainedStageFile(QuerySession session,
            org.pangrova.connector.api.metadata.table.QualifiedTableName source,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selected,
            org.pangrova.protocol.catalog.StageFileSnapshotAuthority.Selection file) {
        pipelineExecutor.authorizeRetainedStageFile(session, source, selected, file);
    }

    /** Independent private read role. Enrollment cannot authorize ordinary dataset reads. */
    public Optional<org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority.ReadPlanner> realtimeHistory(
            org.pangrova.metadata.api.catalog.CatalogDescriptor catalog) {
        return nativeReadReceipts == null ? Optional.empty() : nativeReadReceipts.realtimeHistoryForCatalog(catalog);
    }

    /** Borrows the same exact Native receipt authority as ordinary dispatched reads. */
    public Optional<org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort> nativeReadReceipts(
            org.pangrova.metadata.api.catalog.CatalogDescriptor catalog) {
        return nativeReadReceipts == null ? Optional.empty() : nativeReadReceipts.forCatalog(catalog);
    }

    /** Returns the write authority resolver fixed for this dispatcher lifetime. */
    public WriteAuthorityResolver writeAuthorityResolver() { return writeAuthorityResolver; }

    private static DefaultWorkerSelector createWorkerSelector(
            QueryDispatcherContext deps) {
        return new DefaultWorkerSelector(
                deps.workerManager(), deps.taskScheduler(), deps.cacheAffinityAssigner(),
                deps.spillBudget() != null
                        ? deps.spillBudget() : new SpillBudget(0),
                deps.embeddingModelRegistry(), deps.aiModelRegistry(), modelAuthority(deps),
                deps.taskTracker()::placementLoad,
                deps.taskTracker()::preparedWorkerGrants, deps.taskTracker()::retainsWorkerGrant);
    }

    /** Without an access-control enforcer no governed model can be placed. */
    private static org.pangrova.security.api.authorization.ModelAccessControl modelAuthority(
            QueryDispatcherContext deps) {
        var enforcer = deps.accessControlEnforcer();
        return enforcer == null ? null : enforcer.modelAuthority();
    }

    private static DAGDispatchEngine createDagEngine(
            QueryDispatcherContext deps, QueryLineageCapture lineageCapture,
            TaskCancelRetrier.CancelTask cancelTask) {
        return new DAGDispatchEngine(new DAGDispatchContext(
                deps.dispatcher(), deps.taskTracker(),
                deps.lineageEmitter(), deps.catalogRegistry(),
                deps.taskTimeoutSeconds(),
                deps.adaptiveQueryConfig(),
                deps.speculativeStageHandler(),
                deps.workerManager().requiresLocalShuffle() ? PipelineConfig.LOCAL : PipelineConfig.ENABLED,
                deps.shuffleLifecycleManager(),
                deps.resilienceRegistry(), deps.stateJournal(),
                deps.nativeReadReceiptPorts(),
                lineageCapture),
                buildStageHandlers(deps),
                deps.stageSplitSource(), deps.artifactBindingResolver(),
                deps.generatedValueReadResolver(), cancelTask);
    }

    private static List<org.pangrova.coordinator.query.execution.dispatch
            .dag.handler.StageLifecycleHandler> buildStageHandlers(
            QueryDispatcherContext deps) {
        var handlers = new ArrayList<org.pangrova.coordinator.query.execution
                .dispatch.dag.handler.StageLifecycleHandler>();
        if (deps.shuffleLifecycleManager() != null) {
            handlers.add(new org.pangrova.coordinator.query.execution
                    .dispatch.dag.handler.ShuffleStageHandler(
                    deps.shuffleLifecycleManager()));
        }
        if (deps.resilienceRegistry() != null && !deps.workerManager().requiresLocalShuffle()) {
            handlers.add(new org.pangrova.coordinator.query.execution
                    .dispatch.dag.handler.RetryStageHandler(
                    deps.resilienceRegistry()));
        }
        return List.copyOf(handlers);
    }

}
