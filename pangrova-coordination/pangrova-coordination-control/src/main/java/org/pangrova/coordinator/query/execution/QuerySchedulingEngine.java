/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.coordinator.query.execution;

import org.pangrova.coordinator.query.execution.dispatch.dag.control.RetainedQueryRecoveryPlanner;
import org.pangrova.connector.api.enums.DeleteMutationMode;
import org.pangrova.connector.api.enums.MergeMutationMode;
import org.pangrova.coordinator.query.task.observation.SynchronousInsertObservation;
import org.pangrova.coordinator.query.execution.dispatch.OriginalInputInsertAdmission;
import org.pangrova.coordinator.query.execution.dispatch.MaterializationInsertAdmission;
import org.pangrova.execution.authority.MaterializationScanScope;
import java.util.Optional;

import org.pangrova.parser.api.ast.InsertStatement;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.ast.expression.BinaryExpression;
import org.pangrova.parser.api.ast.statement.dml.DeleteStatement;
import org.pangrova.parser.api.ast.statement.dml.MergeStatement;
import org.pangrova.parser.api.enums.BinaryExpressionOperator;
import org.pangrova.connector.api.metadata.StableRowDelete;
import org.pangrova.coordinator.metadata.ConnectorWriteBindingFactory;
import org.pangrova.execution.write.WriteAuthorityAdmission;
import org.pangrova.query.api.write.WriteAuthorityResolver;
import org.pangrova.query.api.write.WriteAuthorityRequest;
import org.pangrova.query.api.enums.QueryState;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.indexing.IndexAwareSplitFetcher;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.security.SecurityPolicySignatureProvider;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.query.execution.dispatch.dag.DAGDispatchEngine;
import org.pangrova.execution.stage.QueryExecutionScope;
import org.pangrova.execution.stage.intent.RerankIntent;
import org.pangrova.coordinator.query.execution.retrieval.RetrievalIntentCollector;
import org.pangrova.coordinator.scheduler.placement.DefaultWorkerSelector;
import org.pangrova.coordinator.query.stage.Stage;
import org.pangrova.coordinator.query.stage.StageDAG;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime;
import org.pangrova.execution.authority.OriginalSdkWritePlan;
import org.pangrova.coordinator.query.task.write.WriteAllocationIntent;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.LiveQueryCheckpointCapture;
import org.pangrova.shuffle.api.coordinator.ShuffleLifecycleEvidence;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.protocol.rest.config.WriteConfig;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles query scheduling and dispatch to native workers. Every relational
 * query, including constants and zero-row plans, follows the same DAG/Native
 * execution path. The coordinator never evaluates or buffers query rows.
 *
 * <p>Thread safety: all fields are final or volatile. DAGDispatchEngine and
 * WorkerManager are internally thread-safe.</p>
 */
@org.pangrova.common.concurrency.ThreadSafe
final class QuerySchedulingEngine {

    private static final Logger LOG = LoggerFactory.getLogger(
            QuerySchedulingEngine.class);
    private static final String POLICY_CONTEXT_PROPERTY =
            "pangrova.policy_context_hash";
    private static final int SQL_PREVIEW_LIMIT = 80;

    private final SchedulingDependencies deps;
    private final DispatchContextEnricher enricher;
    private final RetrievalIntentCollector retrievalIntents;
    private volatile NativeWriteCommitTracker writeCommitTracker;
    private final WriteAuthorityResolver writeAuthorityResolver;
    private final Optional<OriginalSdkWriteRuntime> originalSdkWrites;

    /**
     * Groups scheduling dependencies into a single parameter object.
     */
    record SchedulingDependencies(
            DAGDispatchEngine dagEngine,
            DefaultWorkerSelector workerSelector,
            WorkerManager workerManager,
            CoordinatorTaskTracker taskTracker,
            CatalogRegistry catalogRegistry,
            IndexAwareSplitFetcher indexAwareSplitFetcher,
            long dagDispatchTimeoutMs) {}

    QuerySchedulingEngine(SchedulingDependencies deps, WriteAuthorityResolver writeAuthorityResolver) {
        this(deps, writeAuthorityResolver, Optional.empty());
    }

    QuerySchedulingEngine(SchedulingDependencies deps, WriteAuthorityResolver writeAuthorityResolver,
            Optional<OriginalSdkWriteRuntime> originalSdkWrites) {
        this.deps = deps;
        this.writeAuthorityResolver = writeAuthorityResolver;
        this.originalSdkWrites = java.util.Objects.requireNonNull(originalSdkWrites);
        this.enricher = new DispatchContextEnricher(deps.indexAwareSplitFetcher());
        this.retrievalIntents = new RetrievalIntentCollector(deps.workerSelector());
    }

    void installPhysicalIndexLookup(QueryDispatcher.PhysicalIndexLookup lookup){enricher.installPhysicalIndexLookup(lookup);}

    void setWriteCommitTracker(NativeWriteCommitTracker tracker) {
        this.writeCommitTracker = tracker;
    }

    DAGDispatchEngine dagEngine() {
        return deps.dagEngine();
    }

    /**
     * Freezes the exact retrieval generation intents for one compiled export source through the
     * same index enrichment and collector live SQL uses. Missing index authority yields no intent.
     */
    List<org.pangrova.execution.stage.intent.RetrievalGenerationIntent> freezeRetrievalArtifactIntents(
            PlannedQuery plannedQuery, QuerySession session, Statement statement, String originalSql) {
        var context = new DispatchQueryContext(Map.of(), originalSql, null);
        var enriched = enricher.enrichWithVectorSearch(plannedQuery, context, session.queryId(),
                session.tenantId(), session.userIdentity() == null ? null : session.userIdentity().principal());
        enriched = enricher.enrichWithReranker(plannedQuery::splitSources, enriched, statement,
                session.queryId(), session.tenantId());
        return retrievalIntents.collectRetrievalArtifactIntents(enriched.vectorSearchNode(),
                enriched.rerankerPlan(), session.tenantId(), plannedQuery.splitSources());
    }

    /** Schedules one original ranked read through the ordinary live output stage and completion owner. */
    CompletionStage<DispatchResult> startOfficialRankedRead(QueryStateMachine state, QuerySession session,
            QueryPipelineExecutor.RankedReadCompile compiled) {
        if (!state.hasJournalOwnership() || state.journalGrant() == null
                || !state.journalGrant().executionId().equals(session.queryId())) {
            throw new IllegalStateException("Private ranked read lacks its original admitted query grant");
        }
        if (!state.tryTransition(QueryState.SCHEDULING)) {
            return CompletableFuture.completedFuture(null);
        }
        var root = new org.pangrova.coordinator.query.stage.StageNode(
                0, compiled.stage(), 1, "OUTPUT", List.of());
        var dag = StageDAG.fromNodes(List.of(root), Map.of(), List.of()).withStages(session.queryId());
        registerStageListeners(dag, state);
        state.markReadOnlyTaskExecution();
        return deps.dagEngine().start(session, dag, compiled.compiler(), deps.workerSelector(),
                deps.dagDispatchTimeoutMs(), QueryExecutionScope.readOnly(session), result -> {
                    state.setResultEndpoint(result.resultEndpoint());
                    state.tryTransition(QueryState.RUNNING);
                });
    }

    // ── Main dispatch entry point ──

    CompletionStage<DispatchResult> startQuery(QueryStateMachine sm, QuerySession session,
            PlannedQuery plannedQuery, DispatchQueryContext ctx, Statement statement) {
        return startQuery(sm, session, plannedQuery, ctx, statement, Optional.empty());
    }

    CompletionStage<DispatchResult> startQuery(QueryStateMachine sm, QuerySession session,
            PlannedQuery plannedQuery, DispatchQueryContext ctx, Statement statement,
            Optional<MaterializationInsertAdmission.Prepared> materialization) {
        return startQuery(sm, session, plannedQuery, ctx, statement, materialization, Optional.empty());
    }

    CompletionStage<DispatchResult> startQuery(QueryStateMachine sm, QuerySession session,
            PlannedQuery plannedQuery, DispatchQueryContext ctx, Statement statement,
            Optional<MaterializationInsertAdmission.Prepared> materialization,
            Optional<OriginalInputInsertAdmission> originalInput) {
        LOG.info("event=dispatch_query queryId={} user={} sql_preview={}",
                session.queryId(),
                session.userIdentity() != null
                        ? session.userIdentity() : "anonymous",
                session.stageImportWrite().isPresent() ? "[Stage FILE values redacted]"
                        : ctx.originalSql() != null && ctx.originalSql().length() > SQL_PREVIEW_LIMIT
                                ? ctx.originalSql().substring(0, SQL_PREVIEW_LIMIT) + "..."
                                : ctx.originalSql());
        DispatchQueryContext effectiveCtx = enricher.enrichWithVectorSearch(
                plannedQuery, ctx, session.queryId(), session.tenantId(),session.userIdentity()==null?null:session.userIdentity().principal());
        effectiveCtx = enricher.enrichWithReranker(
                plannedQuery::splitSources, effectiveCtx, statement, session.queryId(), session.tenantId());
        return dispatchToWorker(
                sm, withPolicyContext(session, plannedQuery), plannedQuery, effectiveCtx, statement,
                materialization, originalInput);
    }

    private static QuerySession withPolicyContext(
            QuerySession session, PlannedQuery securedPlan) {
        String signature = SecurityPolicySignatureProvider.computeEffectiveSignature(
                session.userIdentity(), securedPlan);
        Map<String, String> properties = new java.util.HashMap<>(
                session.sessionProperties());
        properties.put(POLICY_CONTEXT_PROPERTY, signature);
        return session.withSessionProperties(properties);
    }

    // ── Worker dispatch ──

    private CompletionStage<DispatchResult> dispatchToWorker(QueryStateMachine sm,
            QuerySession session, PlannedQuery plannedQuery, DispatchQueryContext ctx, Statement statement,
            Optional<MaterializationInsertAdmission.Prepared> materialization,
            Optional<OriginalInputInsertAdmission> originalInput) {
        if (!sm.tryTransition(QueryState.SCHEDULING)) {
            return CompletableFuture.completedFuture(null);
        }
        if (ctx.dmlWriteContext().isEmpty()) {
            if (materialization.isPresent()) {
                throw new IllegalStateException("Materialization admission must belong to the actual protected INSERT");
            }
            if (originalInput.isPresent()) {
                throw new IllegalStateException("Original input admission must belong to the actual protected INSERT");
            }
            return dispatchByTopology(sm, session, plannedQuery, ctx, Optional.empty());
        }
        if (ctx.rerankerPlan().isPresent() || ctx.vectorSearchNode().isPresent()) {
            if (materialization.isPresent()) {
                throw new IllegalStateException("Qualified materialization requires ordinary relational execution");
            }
            if (originalInput.isPresent()) {
                throw new IllegalStateException("Original input requires ordinary relational execution");
            }
            if (ctx.dmlWriteContext().orElseThrow().realtimeCreate().isPresent()) {
                throw new IllegalStateException("Realtime empty write requires ordinary relational execution");
            }
        }
        var write = ctx.dmlWriteContext().orElseThrow();
        if (write.deleteMutationMode() == DeleteMutationMode.STABLE_ROWS) {
            if (!(statement instanceof DeleteStatement delete) || materialization.isPresent()
                    || originalInput.isPresent() || ctx.rerankerPlan().isPresent() || ctx.vectorSearchNode().isPresent()
                    || session.internalMaterializationExecution() || session.stageImportWrite().isPresent()) {
                throw new IllegalArgumentException("Stable DELETE requires an ordinary protected statement");
            }
            return CompletableFuture.completedFuture(deleteStableRows(sm, session, plannedQuery, write, delete));
        }
        if (session.stageImportWrite().flatMap(
                org.pangrova.query.api.session.StageImportWritePermit::frozenNativeWriter).isPresent()
                && (!(statement instanceof InsertStatement) || !write.partitionSpec().isEmpty()
                        || materialization.isPresent() || originalInput.isPresent()
                        || ctx.vectorSearchNode().isPresent() || ctx.rerankerPlan().isPresent())) {
            throw new IllegalStateException("Frozen FILE intent requires its original relational Native INSERT");
        }
        if (plannedQuery.usesStableRowUpdate()) {
            if (materialization.isPresent() || originalInput.isPresent() || ctx.rerankerPlan().isPresent()
                    || ctx.vectorSearchNode().isPresent() || session.internalMaterializationExecution()
                    || session.stageImportWrite().isPresent()) {
                throw new IllegalArgumentException("Stable row updates require an ordinary protected statement");
            }
            StableRowUpdateAdmission.requireStatement(write, statement);
        }
        var admitted = ensureWriteContextRegistered(
                session, write, materialization, originalInput,
                statement instanceof MergeStatement || plannedQuery.usesStableRowUpdate()
                        || statement instanceof DeleteStatement && write.deleteMutationMode() == DeleteMutationMode.MATCHED_ROWS
                                && writeCommitTracker != null && writeCommitTracker.managedInserts().isPresent()
                        ? Optional.of(plannedQuery) : Optional.empty());
        var registered = writeCommitTracker.peekWriteState(session.queryId());
        if (registered == null) {
            throw new IllegalStateException("Distributed write output handle is not registered: " + session.queryId());
        }
        var dispatched = registered.outputHandle().nativeDatasetFileLimits().isPresent()
                ? plannedQuery.withIsolatedWriteInputs() : plannedQuery;
        return dispatchByTopology(sm, session, dispatched, ctx, admitted).thenCompose(result -> {
            var commit = requireWriteCompletion(sm, session.queryId(), result.taskId());
            deps.dagEngine().armDeadline(commit, deps.dagDispatchTimeoutMs(), () -> new PangrovaException(
                    PangrovaErrorCode.RUNTIME_TASK_FAILED,
                    "Native DML task timed out after " + TimeUnit.MILLISECONDS.toSeconds(deps.dagDispatchTimeoutMs())
                            + "s: queryId=" + session.queryId() + " taskId=" + result.taskId()));
            return commit.thenApply(ignored -> result);
        });
    }

    // ── DAG topology dispatch ──

    /**
     * Ensures a write context is registered with the commit tracker before native
     * DML dispatch, after the single protected compilation. This is the sole
     * allocation path, including CTAS and pre-parsed statement entry points.
     */
    void ensureWriteContextRegistered(
            QuerySession session, DmlWriteContext dmlCtx) {
        ensureWriteContextRegistered(session, dmlCtx, Optional.empty());
    }

    /** The same reservation path owns both ordinary and qualified internal writes. */
    Optional<MaterializationScanScope> ensureWriteContextRegistered(QuerySession session, DmlWriteContext dmlCtx,
            Optional<MaterializationInsertAdmission.Prepared> materialization) {
        return ensureWriteContextRegistered(session, dmlCtx, materialization, Optional.empty(), Optional.empty());
    }

    private Optional<MaterializationScanScope> ensureWriteContextRegistered(QuerySession session,
            DmlWriteContext dmlCtx, Optional<MaterializationInsertAdmission.Prepared> materialization,
            Optional<OriginalInputInsertAdmission> originalInput, Optional<PlannedQuery> mutation) {
        if (materialization.isPresent() && (!session.internalMaterializationExecution()
                || !"INSERT".equals(dmlCtx.writeMode()) || session.stageImportWrite().isPresent())) {
            throw new IllegalArgumentException("Materialization admission requires its actual internal INSERT");
        }
        if (originalInput.isPresent() && materialization.isPresent()) {
            throw new IllegalArgumentException("Original input and materialization admissions are distinct");
        }
        originalInput.ifPresent(admission -> admission.require(
                session, dmlCtx.targetTable(), dmlCtx.writeMode(), dmlCtx.partitionSpec()));
        String queryId = session.queryId();
        requireWritePrerequisites(session);
        var observation = dmlCtx.policyObservation().orElseThrow(() ->
                new IllegalStateException("Distributed write requires actual compiled policy observations"));
        var managed = writeCommitTracker.managedInserts();
        if (managed.isEmpty() && deps.catalogRegistry() == null) {
            throw new IllegalStateException(
                    "Distributed write requires a catalog registry to create its commit context");
        }
        boolean fixedMutation = managed.isPresent() && mutation.isPresent()
                && ("DELETE".equals(dmlCtx.writeMode()) || "MERGE".equals(dmlCtx.writeMode()))
                && session.sqlSessionAdmission().isPresent() && session.stageImportWrite().isEmpty();
        var resolvedFile = originalInput.flatMap(OriginalInputInsertAdmission::resolvedFile);
        if (session.retainedFileAuthority().isPresent() && (resolvedFile.isEmpty() || managed.isEmpty())) {
            throw new SecurityException("Retained FILE requires its exact resolved managed source");
        }
        if (managed.isPresent() && (deps.catalogRegistry() != null || (!fixedMutation && !"INSERT".equals(dmlCtx.writeMode()))
                || session.internalMaterializationExecution()
                || materialization.isPresent() || (originalInput.isPresent() && resolvedFile.isEmpty())
                || dmlCtx.realtimeCreate().isPresent()
                || !dmlCtx.partitionSpec().isEmpty())) {
            throw new SecurityException("Expected one managed INSERT without alternate publication paths");
        }
        var targetTable = dmlCtx.targetTable();
        String catalog = targetTable.catalog();
        String schema = targetTable.schema();
        String table = targetTable.table();
        try {
            var allocationIntent = new WriteAllocationIntent(dmlCtx.writeMode(),
                    staticPartitionBindings(dmlCtx.partitionSpec()));
            var connectorSession = org.pangrova.coordinator.query.session.SessionContextConverter
                    .toConnectorSession(session, catalog, schema);
            var qualifiedName = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                    catalog, schema, table);
            var approval = managed.map(a -> fixedMutation
                    ? a.selectPaimonMutation(session, connectorSession, qualifiedName, dmlCtx.writeMode(), observation)
                    : a.select(session, connectorSession, qualifiedName, observation))
                    .orElse(null);
            if (fixedMutation && (!(approval instanceof ManagedInsertAuthority.OriginalSdk sdk)
                    || sdk.paimonMutationActions().filter(actions -> actions.statementMode().equals(dmlCtx.writeMode())).isEmpty())) {
                throw new SecurityException("Missing the original fixed-PK mutation authorization");
            }
            if (managed.isPresent()) requireManagedStage(session, approval);
            if (managed.isPresent() && resolvedFile.isPresent()) {
                if (!(approval instanceof ManagedInsertAuthority.BlobAppendApproval append)
                        || session.retainedFileAuthority().isPresent() == session.sqlSessionAdmission().isPresent()) {
                    throw new SecurityException("FILE requires one original foreground Blob append authority");
                }
                append.requireFileInput(resolvedFile.orElseThrow());
            }
            var catalogHandle = approval == null ? deps.catalogRegistry().getCatalog(catalog) : approval.catalog();
            if (catalogHandle == null) {
                throw new IllegalStateException(
                        "Distributed write catalog not found: " + catalog);
            }
            dmlCtx.realtimeCreate().ifPresent(admission -> admission.requireTarget(session, targetTable,
                    dmlCtx.writeMode(), dmlCtx.partitionSpec(), catalogHandle.getDescriptor().identity()));
            var metadata = approval == null ? catalogHandle.getMetadata(connectorSession) : approval.metadata();
            var tableHandle = org.pangrova.metadata.resolution.ConnectorTableLookup
                    .requireTableHandle(metadata, connectorSession, qualifiedName);
            var stableUpdate = mutation.filter(PlannedQuery::usesStableRowUpdate)
                    .map(plan -> StableRowUpdateAdmission.bind(plan, dmlCtx, tableHandle,
                            session.tenantId(), metadata, connectorSession));
            if (stableUpdate.isEmpty() && !(fixedMutation && "DELETE".equals(dmlCtx.writeMode()))) {
                mutation.ifPresent(compiled -> compiled.requireCurrentMergeTarget(tableHandle));
            }
            if (approval == null) {
                var control = deps.catalogRegistry().tableControl();
                control.requireManagedForWrite(catalog, schema, table, dmlCtx.writeMode(), control.enforcing()
                        ? resolveTableIdentity(metadata, connectorSession, tableHandle) : Optional.empty());
            } else {
                var actual = metadata.getTableIdentity(connectorSession, tableHandle).orElseThrow();
                if (!approval.tableUuid().equals(actual.formatTableUuid())) {
                    throw new SecurityException("Managed table identity changed before allocation");
                }
            }
            session.stageImportWrite().ifPresent(permit -> requireStageTarget(permit, dmlCtx, catalogHandle,
                    metadata, connectorSession, tableHandle));
            var admittedInput = originalInput.or(() -> metadata.sqlOriginalInputLimits(connectorSession, tableHandle)
                    .map(limits -> {
                        if (materialization.isPresent() || observation.declaration().hasGeneratedColumns()
                                || !observation.writePrivileges().equals(java.util.Set.of(
                                        org.pangrova.security.api.enums.Privilege.INSERT))) {
                            throw new IllegalArgumentException(
                                    "Original Arrow input requires an ordinary protected INSERT");
                        }
                        var input = new OriginalInputInsertAdmission(
                                queryId, session.tenantId(), qualifiedName, limits);
                        input.require(session, targetTable, dmlCtx.writeMode(), dmlCtx.partitionSpec());
                        return input;
                    }));
            boolean sdkWrite = stableUpdate.isEmpty() && materialization.isEmpty() && admittedInput.isEmpty()
                    && (approval == null
                        ? qualifiedOriginalWrite(session, dmlCtx, catalogHandle, metadata,
                                connectorSession, tableHandle)
                        : approval instanceof ManagedInsertAuthority.OriginalSdk
                            && (fixedMutation ? qualifiedMutation(dmlCtx, metadata, connectorSession, tableHandle)
                                    : metadata.supportsOriginalSdkInsert(connectorSession, tableHandle)));
            if (dmlCtx.realtimeCreate().isPresent()
                    && (sdkWrite || materialization.isPresent() || admittedInput.isPresent())) {
                throw new IllegalStateException("Original realtime CREATE requires its ordinary Native sink");
            }
            requireWriteCapability(metadata, connectorSession, tableHandle, dmlCtx, qualifiedName,
                    sdkWrite, stableUpdate.isPresent());
            var deferredAuthority = resolveGeneratedWriteAuthority(
                    qualifiedName, metadata, tableHandle, connectorSession, dmlCtx.writeMode(), observation,
                    session.internalMaterializationExecution(), queryId, admittedInput, approval);
            var reservation = writeCommitTracker.reserveWriteContext(queryId, session.sqlSessionAdmission(),
                    session.maintenanceStatementAuthority(), session.retainedFileAuthority(), approval);
            if (!reservation.owner()) {
                if (materialization.isPresent()) {
                    throw new IllegalStateException(
                            "Existing write context cannot grant another materialization dispatch");
                }
                if (admittedInput.isPresent()) {
                    throw new IllegalStateException(
                            "Existing write context cannot grant another original input dispatch");
                }
                if (dmlCtx.realtimeCreate().isPresent()) {
                    throw new IllegalStateException("Existing write context cannot grant another realtime CREATE");
                }
                var existing = reservation.awaitResult();
                requireSameAdmittedWrite(existing, connectorSession, deferredAuthority, allocationIntent);
                if (existing.outputHandle().requiresOriginalSdkPublication() != sdkWrite) {
                    throw new IllegalStateException("Existing SDK write qualification changed before dispatch");
                }
                StableRowUpdateAdmission.requireAllocation(stableUpdate, existing.outputHandle());
                session.stageImportWrite().ifPresent(permit -> requireStageAllocation(permit, existing.outputHandle()));
                return Optional.empty();
            }
            var admitted = allocateReservedWrite(reservation, new WriteAdmission(queryId, catalog, connectorSession,
                    metadata, tableHandle, dmlCtx, catalogHandle, deferredAuthority, allocationIntent,
                    session.stageImportWrite(), materialization, admittedInput, sdkWrite, stableUpdate, approval));
            LOG.info("event=write_context_auto_registered queryId={} table={} writeMode={}",
                    queryId, targetTable, dmlCtx.writeMode());
            return admitted;
        } catch (org.pangrova.security.api.exception.AccessDeniedException denied) {
            throw denied;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Distributed write context registration failed for queryId="
                            + queryId + " table=" + targetTable, e);
        }
    }

    /** The original Worker joins selection, preparation and observation before returning.
     * No distributed output allocation or second overwrite commit belongs to this path. */
    private DispatchResult deleteStableRows(QueryStateMachine sm, QuerySession session, PlannedQuery plan,
            DmlWriteContext write, DeleteStatement statement) {
        requireWritePrerequisites(session);
        var target = write.targetTable();
        var observation = write.policyObservation().orElseThrow();
        if (!"DELETE".equals(write.writeMode()) || !write.partitionSpec().isEmpty()
                || !observation.writePrivileges().equals(
                        java.util.Set.of(org.pangrova.security.api.enums.Privilege.DELETE))
                || observation.declaration().hasGeneratedColumns() || observation.reads().isEmpty()
                || observation.reads().stream().anyMatch(read -> !read.table().equals(target)
                    || read.observedPolicy().rowFilter().isPresent()
                    || read.observedPolicy().columnMasks().values().stream().anyMatch(Optional::isPresent))) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Stable DELETE requires an untransformed protected read of the same ordinary table");
        }
        var predicate = deletePredicate(statement);
        var catalog = deps.catalogRegistry().getCatalog(target.catalog());
        var connector = org.pangrova.coordinator.query.session.SessionContextConverter
                .toConnectorSession(session, target.catalog(), target.schema());
        var metadata = catalog.getMetadata(connector);
        var handle = org.pangrova.metadata.resolution.ConnectorTableLookup
                .requireTableHandle(metadata, connector, target);
        var selected = plan.splitSources();
        var capabilities = metadata.getTableCapabilities(connector, handle);
        if (!capabilities.supportsWrite() || !capabilities.supportsDelete()
                || handle.plannedDeleteMode() != DeleteMutationMode.STABLE_ROWS || selected.size() != 1
                || !selected.get(0).relationAuthority().base().equals(target)) {
            throw new IllegalStateException("Stable DELETE requires the original target scan");
        }
        var binding = selected.get(0).readBinding().orElseThrow();
        if (!binding.handle().equals(handle)) {
            throw new IllegalStateException("Stable DELETE target changed after protected compilation");
        }
        metadata.validateReadBinding(connector, binding);
        var control = deps.catalogRegistry().tableControl();
        control.requireManagedForWrite(target.catalog(), target.schema(), target.table(), write.writeMode(),
                control.enforcing() ? resolveTableIdentity(metadata, connector, handle) : Optional.empty());
        var receipt = resolveGeneratedWriteAuthority(target, metadata, handle, connector, write.writeMode(),
                observation, false, session.queryId(), Optional.empty(), null);
        if (!sm.tryTransition(QueryState.RUNNING)) {
            throw new IllegalStateException("Stable DELETE lost its admitted execution");
        }
        var completed = metadata.deleteStableRows(connector, handle, predicate, receipt);
        return new DispatchResult(completed.workerHost(), completed.operationId(), null);
    }

    private static StableRowDelete deletePredicate(DeleteStatement statement) {
        if (statement.where().isEmpty()) return new StableRowDelete.AllVisible();
        if (statement.where().orElseThrow() instanceof BinaryExpression binary
                && binary.operator() == BinaryExpressionOperator.EQUAL
                && binary.left() instanceof Identifier field && field.parts().size() == 1
                && binary.right() instanceof Literal literal
                && literal.value() instanceof LiteralValue.IntegerValue integer) {
            return new StableRowDelete.BigintEquality(field.parts().get(0), integer.value());
        }
        throw new UnsupportedOperationException(
                "Stable DELETE requires an unqualified BIGINT column equal to an integer literal or no WHERE");
    }

    private boolean qualifiedOriginalWrite(QuerySession session, DmlWriteContext context,
            org.pangrova.metadata.api.catalog.CatalogHandle catalog, ConnectorMetadata metadata,
            ConnectorSession connectorSession, ConnectorTableHandle table) {
        if (!context.partitionSpec().isEmpty() || session.stageImportWrite().isPresent()
                || session.internalMaterializationExecution()
                || originalSdkWrites.filter(runtime -> runtime.qualifies(catalog.getDescriptor(),
                        session.tenantId())).isEmpty()) {
            return false;
        }
        return switch (context.writeMode()) {
            case "INSERT" -> metadata.supportsOriginalSdkInsert(connectorSession, table);
            case "OVERWRITE" -> metadata.supportsOriginalSdkOverwrite(connectorSession, table);
            case "DELETE" -> context.deleteMutationMode() == DeleteMutationMode.MATCHED_ROWS
                    && table.plannedDeleteMode() == context.deleteMutationMode()
                    && metadata.supportsOriginalSdkDelete(connectorSession, table);
            case "MERGE" -> context.mergeMutationMode() == MergeMutationMode.ORDERED_ACTIONS
                    && table.mergeMutationMode() == context.mergeMutationMode()
                    && metadata.supportsOriginalSdkMerge(connectorSession, table);
            default -> false;
        };
    }

    private static boolean qualifiedMutation(DmlWriteContext context, ConnectorMetadata metadata,
            ConnectorSession session, ConnectorTableHandle table) {
        return switch (context.writeMode()) {
            case "DELETE" -> context.deleteMutationMode() == DeleteMutationMode.MATCHED_ROWS
                    && table.plannedDeleteMode() == DeleteMutationMode.MATCHED_ROWS && metadata.supportsOriginalSdkDelete(session, table);
            case "MERGE" -> context.mergeMutationMode() == MergeMutationMode.ORDERED_ACTIONS
                    && table.mergeMutationMode() == MergeMutationMode.ORDERED_ACTIONS && metadata.supportsOriginalSdkMerge(session, table);
            default -> false;
        };
    }

    Optional<ManagedInsertAuthority> originalManagedWriter() {
        return writeCommitTracker == null ? Optional.empty() : writeCommitTracker.managedInserts();
    }

    private record WriteAdmission(String queryId, String catalogName, ConnectorSession session,
            ConnectorMetadata metadata, ConnectorTableHandle table, DmlWriteContext context,
            org.pangrova.metadata.api.catalog.CatalogHandle catalogHandle,
            org.pangrova.connector.api.commit.WriteAuthorizationReceipt authority,
            WriteAllocationIntent intent,
            java.util.Optional<org.pangrova.query.api.session.StageImportWritePermit> stagePermit,
            Optional<MaterializationInsertAdmission.Prepared> materialization,
            Optional<OriginalInputInsertAdmission> originalInput, boolean sdkWrite,
            Optional<StableRowUpdateAdmission> stableUpdate, ManagedInsertAuthority.Approval approval) {}

    private Optional<MaterializationScanScope> allocateReservedWrite(
            NativeWriteCommitTracker.WriteReservation reservation, WriteAdmission admission) {
        ConnectorOutputTableHandle outputHandle = null;
        try {
            reservation.beginAllocation();
            var originalCreate = admission.context().realtimeCreate();
            if (originalCreate.isPresent()) {
                outputHandle = originalCreate.orElseThrow().beginInsert(
                        admission.metadata(), admission.session(), admission.table());
            } else if (admission.stableUpdate().isPresent()) {
                var update = admission.stableUpdate().orElseThrow();
                outputHandle = update.begin(admission.metadata(), admission.session());
            } else {
                outputHandle = admission.originalInput().isPresent()
                        ? admission.metadata().beginOriginalInputInsert(admission.session(), admission.table(),
                                admission.originalInput().orElseThrow().limits())
                        : beginWrite(admission.metadata(), admission.session(), admission.table(), admission.context());
            }
            StableRowUpdateAdmission.requireAllocation(admission.stableUpdate(), outputHandle);
            var allocated = outputHandle;
            if (admission.approval() != null) {
                var approval = admission.approval();
                var current = approval.requireCurrent();
                if (approval instanceof ManagedInsertAuthority.LanceApproval lance) {
                    requireLanceAllocation(lance, current, allocated);
                }
                boolean original = approval instanceof ManagedInsertAuthority.OriginalSdk;
                if (allocated.requiresOriginalSdkPublication() != original
                        || allocated.nativeWriteAllocation().isPresent()
                                != (approval instanceof ManagedInsertAuthority.LanceApproval)
                        || allocated.nativePhysicalWriteAllocation().isPresent()
                        || (!original && allocated.writeBaseSnapshotId().isEmpty())
                        || allocated.writeBaseSnapshotId().orElse(-1) != approval.snapshotId()
                        || !allocated.tableIdentity().orElseThrow().formatTableUuid().equals(approval.tableUuid())) {
                    throw new SecurityException("Managed INSERT output moved off its original table snapshot");
                }
            }
            admission.context().realtimeCreate().ifPresent(exact -> {
                exact.requireAllocation(admission.session(), allocated);
                exact.requireLiveDeployment(
                        deps.catalogRegistry().requireCurrentCatalogIdentity(admission.catalogName()));
            });
            if (allocated.requiresOriginalSdkPublication() != admission.sdkWrite()) {
                throw new IllegalStateException("Original SDK output differs from its explicit host qualification");
            }
            admission.originalInput().ifPresent(original -> {
                var exact = allocated.nativeOriginalArrowInputAllocation().orElseThrow(() ->
                        new IllegalStateException("Connector did not allocate its explicit original input"));
                if (!exact.limits().equals(original.limits())) {
                    throw new IllegalStateException("Connector original input differs from its admitted bounds");
                }
            });
            admission.stagePermit().ifPresent(permit -> requireStageAllocation(permit, allocated));
            var issued = ConnectorWriteBindingFactory.create(admission.catalogHandle(), allocated);
            if (admission.originalInput().flatMap(OriginalInputInsertAdmission::resolvedMedia).isPresent()) {
                issued = org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.attachRetainedMedia(issued,
                        admission.originalInput().orElseThrow().resolvedMedia().orElseThrow());
            }
            var file = admission.originalInput().flatMap(OriginalInputInsertAdmission::resolvedFile);
            if (file.isPresent()) {
                issued = org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.attachRetainedFile(
                        issued, file.orElseThrow());
            }
            byte[] binding = issued.toByteArray();
            var originalBinding = issued;
            var authority = admission.context().realtimeCreate().map(exact ->
                    org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec
                            .withOriginalRealtimeCreate(admission.authority(), exact.retainedWriteEvidence()))
                    .orElse(admission.authority());
            var scope = admission.materialization().map(prepared ->
                    prepared.persist(allocated, originalBinding, admission.authority()));
            reservation.publish(() -> writeCommitTracker.registerWriteContext(
                    admission.queryId(), admission.catalogName(),
                    allocated, admission.session(), binding, authority, admission.intent(), null,
                    null));
            return scope;
        } catch (RuntimeException | Error failure) {
            reservation.fail(failure, outputHandle);
            throw failure;
        }
    }

    static void requireLanceAllocation(ManagedInsertAuthority.LanceApproval approval,
            ManagedInsertAuthority.Approval current, ConnectorOutputTableHandle allocated) {
        var expected = approval.source();
        var write = allocated.nativeWriteAllocation().orElseThrow();
        var operation = expected.version() == 0 ? org.pangrova.connector.api.enums.NativeWriteOperation.CREATE
                : org.pangrova.connector.api.enums.NativeWriteOperation.APPEND;
        if (!(current instanceof ManagedInsertAuthority.LanceApproval refreshed)
                || !approval.receipt().equals(current.receipt())
                || !approval.tableUuid().equals(expected.tableId())
                || approval.snapshotId() != expected.version()
                || !expected.datasetUri().equals(write.datasetUri())
                || write.readVersion() != expected.version()
                || write.operation() != operation
                || !java.util.Arrays.equals(write.schemaFenceSha256(), expected.schemaSha256())
                || !sameLanceSource(expected, refreshed.source())
                || (approval instanceof ManagedInsertAuthority.BlobGenesisApproval) != (current instanceof ManagedInsertAuthority.BlobGenesisApproval)
                || (approval instanceof ManagedInsertAuthority.BlobAppendApproval) != (current instanceof ManagedInsertAuthority.BlobAppendApproval)
                || !sameLanceSource(expected, (approval instanceof ManagedInsertAuthority.BlobGenesisApproval
                        ? allocated.originalBlobGenesisSource() : approval instanceof ManagedInsertAuthority.BlobAppendApproval
                          ? allocated.originalBlobAppendSource() : allocated.nativeDatasetFileSource()).orElseThrow())) {
            throw new SecurityException("Managed Lance allocation differs from its authorized source");
        }
        if (approval instanceof ManagedInsertAuthority.StageApproval stage
                && (!(current instanceof ManagedInsertAuthority.StageApproval selected)
                        || !stage.permit().equals(selected.permit()))) {
            throw new SecurityException("Stage permit changed during allocation");
        }
    }

    private static boolean sameLanceSource(org.pangrova.connector.api.metadata.SourceTableState left,
            org.pangrova.connector.api.metadata.SourceTableState right) {
        return left.key().equals(right.key()) && left.tableId().equals(right.tableId())
                && left.datasetUri().equals(right.datasetUri()) && left.generation() == right.generation()
                && left.revision() == right.revision() && left.version() == right.version()
                && left.rows() == right.rows() && java.util.Arrays.equals(left.schemaSha256(), right.schemaSha256())
                && java.util.Arrays.equals(left.payload(), right.payload());
    }

    static void requireManagedStage(QuerySession session, ManagedInsertAuthority.Approval approval) {
        var expected = session.stageImportWrite();
        if (approval.retainedFileAuthority().orElse(null) != session.retainedFileAuthority().orElse(null)
                || session.retainedFileAuthority().isPresent() && (expected.isPresent()
                || !(approval instanceof ManagedInsertAuthority.BlobExtentApproval))) {
            throw new SecurityException("FILE input must match the admitted Blob write");
        }
        if (approval instanceof ManagedInsertAuthority.StageApproval stage) {
            var permit = expected.orElseThrow(() -> new SecurityException("Missing Stage import approval"));
            if (session.sqlSessionAdmission().isPresent() || !permit.equals(stage.permit())
                    || !session.queryId().equals(permit.childExecutionId())
                    || !permit.physicalTableId().equals(stage.tableUuid())
                    || permit.baseVersion() != stage.snapshotId()) {
                throw new SecurityException("Stage write approval changed before allocation");
            }
        } else if (expected.isPresent()) {
            throw new SecurityException("Stage import requires its original approval");
        }
    }

    private static void requireStageTarget(org.pangrova.query.api.session.StageImportWritePermit permit,
            DmlWriteContext context, org.pangrova.metadata.api.catalog.CatalogHandle catalog,
            ConnectorMetadata metadata, ConnectorSession session, ConnectorTableHandle handle) {
        var target = context.targetTable();
        var descriptor = catalog.getDescriptor();
        var identity = metadata.getTableIdentity(session, handle).orElseThrow(() ->
                new org.pangrova.security.api.exception.AccessDeniedException(
                        "Stage physical table identity unavailable"));
        if (!"INSERT".equals(context.writeMode()) || !target.catalog().equals(permit.catalog())
                || !target.schema().equals(permit.schema()) || !target.table().equals(permit.table())
                || !descriptor.incarnationId().equals(permit.catalogIncarnation())
                || descriptor.revision() != permit.catalogRevision()
                || !identity.formatTableUuid().equals(permit.physicalTableId())) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Stage target changed before allocation");
        }
    }

    private static void requireStageAllocation(org.pangrova.query.api.session.StageImportWritePermit permit,
                                               ConnectorOutputTableHandle handle) {
        if (handle.tableIdentity().filter(identity -> identity.formatTableUuid()
                .equals(permit.physicalTableId())).isEmpty()) {
            throw new org.pangrova.security.api.exception.AccessDeniedException("Stage physical allocation changed");
        }
        if (handle.writeBaseSnapshotId().orElse(-1) != permit.baseVersion()) {
            throw new org.pangrova.common.exception.PangrovaException(
                    org.pangrova.common.enums.PangrovaErrorCode.DML_CONFLICT_DETECTED,
                    "Stage destination advanced after its immutable child write binding");
        }
    }

    private static java.util.Optional<org.pangrova.connector.api.metadata.table.TableIdentity>
            resolveTableIdentity(ConnectorMetadata metadata, ConnectorSession session,
                    ConnectorTableHandle handle) {
        try {
            return metadata.getTableIdentity(session, handle);
        } catch (RuntimeException unavailable) {
            // The control record carries the identity that admission must fence
            // against; an unavailable observation is treated as no evidence.
            return java.util.Optional.empty();
        }
    }

    private void requireWritePrerequisites(QuerySession session) {
        if (session.tenantId() == null || session.tenantId().isBlank()) {
            throw new IllegalArgumentException("Distributed write requires a resolved tenant identity");
        }
        if (writeCommitTracker == null) {
            throw new IllegalStateException("Distributed write requires a commit tracker");
        }
    }

    private static void requireSameAdmittedWrite(NativeWriteCommitTracker.WriteCommitState existing,
            ConnectorSession current, org.pangrova.connector.api.commit.WriteAuthorizationReceipt authority,
            WriteAllocationIntent allocationIntent) {
        if (!existing.authorizationReceipt().equals(authority)
                || !existing.allocationIntent().equals(allocationIntent)
                || !existing.session().getUser().equals(current.getUser())
                || !java.util.Objects.equals(existing.session().getProperties().get("tenant_id"),
                        current.getProperties().get("tenant_id"))) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "A query write context cannot be reused with different authority or declaration");
        }
    }

    private org.pangrova.connector.api.commit.WriteAuthorizationReceipt resolveGeneratedWriteAuthority(
            org.pangrova.connector.api.metadata.table.QualifiedTableName table,
            ConnectorMetadata metadata, ConnectorTableHandle handle,
            ConnectorSession session, String writeMode, WritePolicyObservation observation,
            boolean internalMaterializationExecution, String queryId, Optional<OriginalInputInsertAdmission> input,
            ManagedInsertAuthority.Approval approval) {
        var file = input.flatMap(OriginalInputInsertAdmission::resolvedFile);
        var retainedMediaColumn = input.flatMap(OriginalInputInsertAdmission::resolvedMedia)
                .map(media -> media.getSelection().getFieldName())
                .or(() -> file.map(org.pangrova.protocol.catalog.OriginalRetainedFile::column));
        var currentMetadata = metadata.getTableMetadata(session, handle);
        var definitions = org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec.decode(
                currentMetadata.properties());
        var currentDeclaration = org.pangrova.connector.api.commit.WriteDeclarationSnapshot.capture(
                table, currentMetadata, definitions.toByteArray(), definitions.getDefinitionsCount() != 0);
        if (!currentDeclaration.equals(observation.declaration())) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Compiled write declaration changed before admission");
        }
        return WriteAuthorityAdmission.resolve(
                new WriteAuthorityRequest(table, session, writeMode,
                        observation.reads(), observation.writePrivileges(), observation.declaration(),
                        internalMaterializationExecution,
                        observation.synchronousInsert().map(proof -> proof.forExecution(queryId)), retainedMediaColumn,
                        file.map(org.pangrova.protocol.catalog.OriginalRetainedFile::source)),
                definitions, approval == null ? writeAuthorityResolver : request -> approval.receipt());
    }

    /**
     * Rejects a write the connector has not declared. Undeclared capabilities are
     * unsupported, so a connector cannot enter the write path by omission.
     */
    private static void requireWriteCapability(ConnectorMetadata metadata,
            ConnectorSession session, ConnectorTableHandle table, DmlWriteContext context,
            org.pangrova.connector.api.metadata.table.QualifiedTableName target, boolean sdkWrite,
            boolean stableUpdate) {
        var capabilities = metadata.getTableCapabilities(session, table);
        String mode = context.writeMode().toUpperCase(java.util.Locale.ROOT);
        boolean requiresDelete = mode.equals("DELETE") || mode.equals("UPDATE")
                || mode.equals("MERGE");
        // A matched MERGE may already have been lowered to OVERWRITE. The
        // protected statement retains its actual actions even after lowering.
        if (!sdkWrite && !stableUpdate && (table.requiresStableRowIdentity() || table.supportsStableRowUpdate())
                && (requiresDelete || !context.policyObservation().orElseThrow().writePrivileges()
                        .equals(java.util.Set.of(org.pangrova.security.api.enums.Privilege.INSERT)))) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "A whole-table write cannot preserve stable row identity for " + target);
        }
        if (context.deleteMutationMode() == DeleteMutationMode.MATCHED_ROWS
                && (!sdkWrite || table.plannedDeleteMode() != context.deleteMutationMode())) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Matched-row DELETE requires its explicitly qualified original SDK role");
        }
        if (context.mergeMutationMode() == MergeMutationMode.ORDERED_ACTIONS
                && (!sdkWrite || table.mergeMutationMode() != context.mergeMutationMode())) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Ordered-action MERGE requires its explicitly qualified original SDK role");
        }
        if (requiresDelete && !capabilities.supportsDelete() && !sdkWrite && !stableUpdate) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    metadata.getClass().getSimpleName() + " does not support "
                            + mode + " on " + target + " (no delete capability declared)");
        }
        if (!capabilities.supportsWrite() && !sdkWrite) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    metadata.getClass().getSimpleName() + " does not support writes on "
                            + target + " (no write capability declared)");
        }
    }

    private static ConnectorOutputTableHandle beginWrite(
            ConnectorMetadata metadata, ConnectorSession session,
            ConnectorTableHandle table, DmlWriteContext context) {
        return switch (context.writeMode()) {
            case "INSERT" -> metadata.beginInsert(session, table);
            case "DELETE" -> context.deleteMutationMode() == DeleteMutationMode.MATCHED_ROWS
                    ? metadata.beginDelete(session, table) : overwrite(metadata, session, table, context);
            case "MERGE" -> context.mergeMutationMode() == MergeMutationMode.ORDERED_ACTIONS
                    ? metadata.beginMerge(session, table) : overwrite(metadata, session, table, context);
            case "OVERWRITE", "UPDATE" -> overwrite(metadata, session, table, context);
            default -> throw new IllegalArgumentException(
                    "Unsupported distributed write mode: " + context.writeMode());
        };
    }

    private static ConnectorOutputTableHandle overwrite(ConnectorMetadata metadata, ConnectorSession session,
            ConnectorTableHandle table, DmlWriteContext context) {
        return context.partitionSpec().isEmpty() ? metadata.beginOverwrite(session, table)
                : metadata.beginOverwrite(session, table, staticPartitionBindings(context.partitionSpec()));
    }

    private static Map<String, String> staticPartitionBindings(List<String> specification) {
        Map<String, String> result = new java.util.TreeMap<>();
        for (String binding : specification) {
            int separator = binding.indexOf('=');
            if (separator <= 0 || result.putIfAbsent(binding.substring(0, separator),
                    binding.substring(separator + 1)) != null) {
                throw new IllegalArgumentException(
                        "Static overwrite partition bindings must be unique name=value pairs");
            }
        }
        return Map.copyOf(result);
    }

    private Optional<ShuffleLifecycleEvidence> retainOrdinaryCheckpoint(
            QueryStateMachine state, QuerySession session, PlannedQuery plan, DispatchQueryContext ctx,
            org.pangrova.planner.analysis.FragmentedPlan fragments,
            boolean materialized, boolean retrieval) {
        if (deps.dagEngine().supportsRecoveryCheckpoint() && !materialized && !retrieval) {
            return LiveQueryCheckpointCapture.retain(state, session, plan, fragments, ctx.compiler(),
                    ctx.preOptColumnNames(), ctx.observedPolicies(), deps.catalogRegistry(),
                    deps.dagEngine().recoveryAdaptivePolicy());
        }
        return Optional.empty();
    }

    org.pangrova.planner.analysis.FragmentedPlan ordinaryFragments(QuerySession session, PlannedQuery plan,
            org.pangrova.planner.analysis.SqlCompiler compiler, int workerCount) {
        var fixed = fixedPaimonDelete(session,plan,compiler);
        if (fixed.isPresent()) return fixed.orElseThrow();
        boolean usesDefaultDrivers = !session.sessionProperties().containsKey("velox.max_drivers");
        int limit = deps.dagEngine().prefersSingleReadRoot(session, plan) ? 1 : clusterParallelismLimit(workerCount);
        return compiler.fragmentQueryForCluster(plan, limit,
                parallelism -> usesDefaultDrivers
                        ? deps.workerSelector().estimateMaximumTaskDrivers(workerCount, parallelism) : 0,
                deps.dagEngine().supportsBroadcastExchange());
    }

    private Optional<org.pangrova.planner.analysis.FragmentedPlan> fixedPaimonDelete(QuerySession session,PlannedQuery plan, org.pangrova.planner.analysis.SqlCompiler compiler) {
        if (writeCommitTracker==null || plan.dmlWriteTarget().isEmpty()) return Optional.empty();
        var entry=writeCommitTracker.peekWriteState(session.queryId());
        if (entry==null || !java.util.Set.of("DELETE","MERGE").contains(entry.allocationIntent().sqlWriteMode())
                || !entry.outputHandle().requiresOriginalSdkPublication()) return Optional.empty();
        var approval=writeCommitTracker.managedApproval(session.queryId(),entry);
        if (!(approval instanceof org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.OriginalSdk sdk)
                || sdk.paimonMutationActions().isEmpty()) return Optional.empty();
        var actions=sdk.paimonMutationActions().orElseThrow();
        if (!entry.allocationIntent().sqlWriteMode().equals(actions.statementMode())
                || !sdk.receipt().equals(entry.authorizationReceipt()) || session.internalMaterializationExecution()
                || session.stageImportWrite().isPresent()
                || writeCommitTracker.requireAdmission(session.queryId(),entry)!=session.sqlSessionAdmission().orElseThrow()) {
            throw new SecurityException("Fixed-PK writer lost its original SQL admission");
        }
        var original=sdk.requireCurrent();
        var bytes=com.google.protobuf.ByteString.copyFrom(plan.observeWriteInput(compiler).serialized().planBytes());
        var graph=actions.modeTag()==2
                ? plan.fragmentCurrentPaimonMerge(original.receipt().declaration().table(),original.tableUuid(),original.snapshotId(),actions,bytes)
                : plan.fragmentCurrentPaimonDelete(original.receipt().declaration().table(),original.tableUuid(),original.snapshotId());
        sdk.bindPaimonDeletePlan(bytes);
        return Optional.of(graph);
    }

    private static int clusterParallelismLimit(int workerCount) {
        int tasksPerWorker = org.pangrova.coordinator.scheduler.placement.WorkerSelector
                .MAX_TASKS_PER_WORKER;
        return workerCount > Integer.MAX_VALUE / tasksPerWorker
                ? Integer.MAX_VALUE : Math.max(1, workerCount * tasksPerWorker);
    }

    private CompletionStage<DispatchResult> dispatchByTopology(
            QueryStateMachine sm,
            QuerySession session,
            PlannedQuery plannedQuery,
            DispatchQueryContext ctx, Optional<MaterializationScanScope> materialization) {
        var artifactIntents = retrievalIntents.collectRetrievalArtifactIntents(ctx.vectorSearchNode(),
                ctx.rerankerPlan(), session.tenantId(), plannedQuery.splitSources());
        int workerCount = deps.workerSelector().activeWorkerCount();
        int clusterParallelismLimit = clusterParallelismLimit(workerCount);
        var merge = retrievalIntents.collectRetrievalMergeIntent(ctx.vectorSearchNode(), ctx.rerankerPlan());
        java.util.Optional<RerankIntent> rerank =
                retrievalIntents.collectRerankIntent(ctx.rerankerPlan(), session.userIdentity());
        boolean needsRetrievalReducer = merge.isPresent() || rerank.isPresent();
        boolean supportsBroadcastExchange = deps.dagEngine().supportsBroadcastExchange();
        var fragments = artifactIntents.isEmpty() && !needsRetrievalReducer
                ? ordinaryFragments(session, plannedQuery, ctx.compiler(), workerCount)
                : plannedQuery.fragmentWithPhysicalRetrievalIdentity(
                        clusterParallelismLimit, needsRetrievalReducer, supportsBroadcastExchange);
        ctx.vectorSearchNode().ifPresent(vector -> LOG.info(
                "event=vector_retrieval_plan queryId={} indexId={} intentCount={} stageCount={}",
                session.queryId(), vector.indexId(), artifactIntents.size(),
                fragments.stages().size()));
        if (session.stageImportWrite().flatMap(
                org.pangrova.query.api.session.StageImportWritePermit::frozenNativeWriter).isPresent()
                && (ctx.dmlWriteContext().isEmpty() || fragments.stages().size() != 1)) {
            throw new IllegalStateException("Frozen FILE intent requires one original Native execution stage");
        }
        StageDAG rawDag = StageDAG.fromFragmentedPlan(fragments);
        StageDAG dag = rawDag.withStages(session.queryId());
        registerStageListeners(dag, sm);

        WriteConfig writeConfig = ctx.dmlWriteContext()
                .map(d -> new WriteConfig(d.targetTable().toString(), d.writeMode(),
                        d.partitionSpec(), writeFileFormat(session.queryId()), 0,
                        connectorWriteBinding(session.queryId())))
                .orElse(null);
        Optional<ShuffleLifecycleEvidence> evidence = Optional.empty();
        if (writeConfig == null && dag.stages().stream().noneMatch(stage -> "WRITE".equals(stage.taskType()))) {
            sm.markReadOnlyTaskExecution();
            evidence = retainOrdinaryCheckpoint(sm, session, plannedQuery, ctx, fragments,
                    materialization.isPresent(), !artifactIntents.isEmpty() || needsRetrievalReducer);
        }
        var dagQueryContext = new QueryExecutionScope(
                new org.pangrova.execution.authority.StageExecutionContext.Live(session, materialization,
                        originalSdkPlan(sm, session, writeConfig),
                        session.userIdentity() == null ? Optional.empty() : Optional.ofNullable(sm.journalGrant())),
                ctx.snapshotOverrides(), ctx.originalSql(),
                ctx.preOptColumnNames(), writeConfig,
                artifactIntents,
                merge, rerank);

        var synchronousInsert = ctx.dmlWriteContext().flatMap(DmlWriteContext::policyObservation)
                .flatMap(WritePolicyObservation::synchronousInsert)
                .map(proof -> {
                    var state = writeCommitTracker.peekWriteState(session.queryId());
                    if (state == null) {
                        throw new IllegalStateException("Synchronous INSERT lost its original write allocation");
                    }
                    return SynchronousInsertObservation.fromReceipt(proof, session.queryId(),
                            state.authorizationReceipt());
                });
        return deps.dagEngine().start(session, dag, ctx.compiler(), deps.workerSelector(),
                deps.dagDispatchTimeoutMs(), dagQueryContext, synchronousInsert, evidence,
                ready -> onTaskReady(sm, ctx, ready.resultEndpoint()))
                .thenApply(result -> {
                    sm.tryTransition(QueryState.RUNNING);
                    return result;
                });
    }

    /** Sends the untouched original result through the ordinary Worker endpoint and completion lifecycle. */
    CompletionStage<DispatchResult> continueOriginalResult(RetainedQueryRecoveryPlanner.Prepared prepared,
            java.util.function.Predicate<org.pangrova.coordinator.worker.WorkerInfo> placement, Runnable onCommitted,
            java.util.function.Consumer<org.pangrova.common.client.result.ResultEndpoint> resultReady) {
        return deps.dagEngine().continueOriginalResult(prepared.issuance(), deps.workerSelector(),
                placement, deps.dagDispatchTimeoutMs(), onCommitted,
                ready -> resultReady.accept(ready.resultEndpoint()));
    }

    CompletionStage<org.pangrova.shuffle.api.ShuffleCommitReceipt> continueOriginalCompute(
            RetainedQueryRecoveryPlanner.PreparedAdaptive prepared,
            RetainedQueryRecoveryPlanner.RegisteredAdaptiveCompute registered,
            java.util.function.Predicate<org.pangrova.coordinator.worker.WorkerInfo> placement, Runnable onCommitted) {
        return deps.dagEngine().continueOriginalCompute(prepared, registered, deps.workerSelector(),
                placement, deps.dagDispatchTimeoutMs(), onCommitted);
    }

    private Optional<OriginalSdkWritePlan> originalSdkPlan(QueryStateMachine state, QuerySession session,
            WriteConfig write) {
        if (write == null || writeCommitTracker == null) return Optional.empty();
        var admitted = writeCommitTracker.peekWriteState(session.queryId());
        if (admitted == null) return Optional.empty();
        if (!admitted.outputHandle().requiresOriginalSdkPublication()) {
            if (writeCommitTracker.managedInserts().isEmpty() || session.sqlSessionAdmission().isEmpty())
                return Optional.empty();
            final org.pangrova.protocol.v2.WriteOutputBinding output;
            try { output=org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(admitted.writeOutputBinding()); }
            catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new IllegalArgumentException("Malformed original managed output",malformed);
            }
            if (!output.hasConnector() || !"iceberg".equals(output.getConnector().getCatalog().getConnectorProvider()))
                return Optional.empty();
            var original=writeCommitTracker.managedApproval(session.queryId(),admitted);
            if (!original.ordinaryIcebergAppend()) return Optional.empty();
            if (!original.receipt().equals(admitted.authorizationReceipt())
                    || writeCommitTracker.requireStatementAuthority(session.queryId(),admitted)
                        !=session.originalStatementAuthority().orElseThrow())
                throw new SecurityException("Partitioned write lost its original statement");
            var frozen=original.partitionedAppendPlan(state.journalGrant(),session.tenantId(),admitted.writeOutputBinding());
            if (frozen.isPresent()) {
                if(!state.hasJournalOwnership() || state.journalGrant()==null
                        || !state.journalGrant().executionId().equals(session.queryId()))
                    throw new SecurityException("Partitioned write has no live original owner");
                frozen.orElseThrow().requireWrite(write);
            }
            return frozen;
        }
        var owner = state.journalGrant();
        if (owner == null || !state.hasJournalOwnership() || !owner.executionId().equals(session.queryId())) {
            throw new IllegalStateException("Original SDK write requires its live durable query owner");
        }
        if (writeCommitTracker.managedInserts().isPresent()) {
            var selected = writeCommitTracker.managedApproval(session.queryId(), admitted);
            if (!(selected instanceof ManagedInsertAuthority.OriginalSdk original)
                    || !selected.receipt().equals(admitted.authorizationReceipt())
                    || writeCommitTracker.requireStatementAuthority(session.queryId(), admitted)
                            != session.originalStatementAuthority().orElseThrow()) {
                throw new SecurityException("Managed SDK write lost its original statement");
            }
            var plan = original.prepare(owner, session.tenantId(), admitted.writeOutputBinding());
            plan.requireWrite(write);
            return Optional.of(plan);
        }
        var catalog = deps.catalogRegistry().getCatalog(admitted.catalogName()).getDescriptor();
        var runtime = originalSdkWrites.filter(value -> value.qualifies(catalog, session.tenantId())).orElseThrow(
                () -> new IllegalStateException("Original SDK write lost its exact host qualification"));
        try {
            var output = org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(admitted.writeOutputBinding());
            var plan = runtime.prepare(owner, session.tenantId(), catalog, admitted.outputHandle(), output);
            plan.requireWrite(write);
            return Optional.of(plan);
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Original SDK output binding is malformed", malformed);
        }
    }

    static void onTaskReady(QueryStateMachine sm, DispatchQueryContext context,
                            org.pangrova.common.client.result.ResultEndpoint endpoint) {
        // A WRITE task emits commit metadata, not a Flight result. Publish its
        // bounded control-plane acknowledgement after the fenced catalog commit.
        if (context.dmlWriteContext().isEmpty()) {
            sm.setResultEndpoint(endpoint);
        }
        sm.tryTransition(QueryState.RUNNING);
        if (context.dmlWriteContext().isPresent()) {
            sm.markWriteDispatchReady();
        }
    }

    private String connectorWriteBinding(String queryId) {
        if (writeCommitTracker == null || deps.catalogRegistry() == null
                && writeCommitTracker.managedInserts().isEmpty()) {
            throw new IllegalStateException(
                    "Distributed write binding requires commit tracker and catalog registry");
        }
        var writeState = writeCommitTracker.peekWriteState(queryId);
        if (writeState == null) {
            throw new IllegalStateException(
                    "Distributed write output handle is not registered: " + queryId);
        }
        return java.util.Base64.getEncoder().encodeToString(writeState.writeOutputBinding());
    }

    private String writeFileFormat(String queryId) {
        var state = writeCommitTracker.peekWriteState(queryId);
        if (state == null) {
            throw new IllegalStateException("Distributed write output handle is not registered: " + queryId);
        }
        return state.outputHandle().nativeWriteFileFormat();
    }

    // ── Task completion ──

    CompletionStage<DispatchResult> awaitRealtimeInitialWriteDrain(QueryStateMachine query, QuerySession session,
            org.pangrova.coordinator.query.statement.OriginalRealtimeEventCreate admission, DispatchResult result,
            java.util.concurrent.Executor executor) {
        admission.requireOwner(session);
        java.util.Objects.requireNonNull(result, "Original realtime initial write result");
        var drain = deps.taskTracker().sealRealtimeInitialWrite(session.queryId(), result.taskId(), result.workerId());
        return RealtimeInitialWriteCompletion.await(query, result, drain, deps.dagEngine()::armDeadline,
                System::currentTimeMillis, () -> {
                    deps.taskTracker().requireOpenRealtimeInitialWrites();
                    admission.requireOwner(session);
                }, executor);
    }

    static CompletableFuture<QueryState> requireWriteCompletion(QueryStateMachine query, String queryId,
            String taskId) {
        return query.nativeWriteCompletionReady().thenApply(terminal -> {
            if (terminal != QueryState.FINISHED) {
                throw new PangrovaException(PangrovaErrorCode.RUNTIME_TASK_FAILED,
                        "Native DML task failed: queryId=" + queryId
                                + " taskId=" + taskId + " state=" + terminal
                                + " error=" + query.getError().map(error -> error.message()).orElse("none"));
            }
            return terminal;
        });
    }

    // ── Split and stage infrastructure ──

    void registerStageListeners(StageDAG dag, QueryStateMachine querySm) {
        for (Stage stage : dag.stageEntities()) {
            stage.stateMachine().addStateChangeListener(
                    (stageId, oldState, newState) ->
                            querySm.updateStageState(stageId, newState));
        }
    }
}
