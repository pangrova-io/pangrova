package org.pangrova.coordinator.query.execution;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.enums.MergeMutationMode;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RealtimeHistoryBase;
import org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.HistoryPin;
import org.pangrova.security.api.authorization.TableReadPolicySource;
import org.pangrova.coordinator.query.execution.dispatch.MaterializationInsertAdmission;
import org.pangrova.coordinator.query.execution.dispatch.OriginalInputInsertAdmission;
import org.pangrova.coordinator.query.execution.dispatch.RetainedStageFileInsert;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.RetainedQueryRecoveryPlanner;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.substrait.CompiledScanSchemas;

import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.query.session.SessionTableNames;
import org.pangrova.query.api.enums.QueryState;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.coordinator.materialization.contract.PinnedEmptySourceRead;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.query.execution.phase.CompilationPhase;
import org.pangrova.coordinator.query.execution.phase.DistributedDispatchPhase;
import org.pangrova.coordinator.query.execution.phase.QueryExecutionContext;
import org.pangrova.coordinator.query.execution.phase.QueryExecutionPhase;
import org.pangrova.coordinator.query.execution.phase.QueryLifecycleCoordinator;
import org.pangrova.coordinator.query.execution.phase.StatementDispatchPhase;
import org.pangrova.coordinator.query.execution.security.SecurityPolicyApplier;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.audit.QueryLineageCapture;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.observability.tracing.QueryTracer;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.dml.MergeStatement;
import org.pangrova.parser.api.ast.statement.IncrementalReadStatement;
import org.pangrova.parser.syntax.TimeTravelSqlClauses;
import org.pangrova.parser.syntax.TimeTravelSqlClauses.Analysis;
import org.pangrova.parser.api.ast.statement.dml.DeleteStatement;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.api.exception.PlannerException;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.observability.api.tracing.Span;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles the core query execution pipeline: compiling SQL, dispatching DML statements,
 * and coordinating the phase-based execution flow.
 *
 * <p>Thread safety: stateless beyond references to thread-safe collaborators.</p>
 */
@org.pangrova.common.concurrency.ThreadSafe
final class QueryPipelineExecutor {

    private static final int SQL_PREVIEW_LIMIT = 80;

    private static final Logger LOG = LoggerFactory.getLogger(QueryPipelineExecutor.class);

    private final SecurityPolicyApplier securityPolicyApplier;
    private final StatementDispatcher statementDispatcher;
    private final QueryTracer queryTracer;
    private final QueryLineageCapture lineageCapture;
    private final CompilationPhase compilation;
    private final List<QueryExecutionPhase> pipelinePhases;
    private final QuerySchedulingEngine schedulingEngine;
    private final CatalogRegistry catalogRegistry;
    private final org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts nativeReadReceipts;
    private final ViewExpander viewExpander;
    private volatile org.pangrova.planner.advisor.QueryPatternRecorder patternRecorder;

    QueryPipelineExecutor(SecurityPolicyApplier securityPolicyApplier,
                          StatementDispatcher statementDispatcher,
                          QueryTracer queryTracer,
                          QueryLineageCapture lineageCapture,
                          QuerySchedulingEngine schedulingEngine,
                          CatalogRegistry catalogRegistry) {
        this(securityPolicyApplier, statementDispatcher, queryTracer, lineageCapture, schedulingEngine,
                catalogRegistry, null);
    }

    QueryPipelineExecutor(SecurityPolicyApplier securityPolicyApplier, StatementDispatcher statementDispatcher,
            QueryTracer queryTracer, QueryLineageCapture lineageCapture, QuerySchedulingEngine schedulingEngine,
            CatalogRegistry catalogRegistry,
            org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts nativeReadReceipts) {
        this.nativeReadReceipts = nativeReadReceipts;
        this.securityPolicyApplier = securityPolicyApplier;
        this.statementDispatcher = statementDispatcher;
        this.queryTracer = queryTracer;
        this.lineageCapture = lineageCapture;
        this.schedulingEngine = schedulingEngine;
        this.catalogRegistry = catalogRegistry;
        this.viewExpander = new ViewExpander(catalogRegistry);
        this.compilation = new CompilationPhase(
                (plan, session) -> {
                    var observed = securityPolicyApplier.applyPoliciesObserved(plan, session);
                    return new CompilationPhase.ProtectedPlan(observed.plan(), observed.policies());
                },
                this::extractTimeTravelFromSql, lineageCapture, ignored -> securityPolicyApplier.getCompiler(),
                (table, original) -> securityPolicyApplier.requireBranchRead(
                        table.catalog(), table.schema(), table.table(), original));
        this.pipelinePhases = buildPipeline();
    }

    void discardControlResult(String queryId) {
        if (statementDispatcher != null) statementDispatcher.discardControlResult(queryId);
    }

    // ── Pipeline execution ──

    void setPatternRecorder(org.pangrova.planner.advisor.QueryPatternRecorder recorder) {
        this.patternRecorder = recorder;
    }

    /**
     * Executes statement dispatch, protected compilation, and distributed dispatch.
     */
    CompletionStage<DispatchResult> doExecute(QueryStateMachine sm, String sql, QuerySession session) {
        if (!sm.tryTransition(QueryState.PLANNING)) {
            return CompletableFuture.completedFuture(null);
        }
        Span querySpan = queryTracer != null
                ? queryTracer.startQuerySpan(session.queryId(), sql) : null;
        try {
            var parsed = TimeTravelSqlClauses.extract(sql);
            if (parsed.statement() instanceof Query query) {
                var search = OfficialRankedSql.match(query);
                if (search.isPresent()) {
                    var ranked = prepareSearch(search.orElseThrow(), session);
                    lineageCapture.captureDeclaredColumnNames(session.queryId(), ranked.stage().queryOutputColumns());
                    return schedulingEngine.startOfficialRankedRead(sm, session, ranked)
                            .whenComplete((result, failure) -> {
                                if (querySpan != null) querySpan.end();
                            });
                }
            }
            var compiler = securityPolicyApplier.getCompiler();
            QueryExecutionContext initialCtx;
            if (parsed.statement() instanceof IncrementalReadStatement changes) {
                var incremental = IncrementalSql.bind(parsed, changes, session);
                initialCtx = QueryExecutionContext.initial(sm, incremental.analysis(), incremental.session(), compiler);
            } else {
                initialCtx = QueryExecutionContext.initial(sm, parsed, session, compiler);
            }
            String primaryTable = patternRecorder != null && parsed.statement() instanceof Query query
                    ? extractFirstBaseTable(query) : "unknown";
            var coordinator = new QueryLifecycleCoordinator(
                    pipelinePhases,
                    () -> LOG.debug("event=query_start queryId={}", session.queryId()),
                    () -> {
                        LOG.debug("event=query_end queryId={}", session.queryId());
                        recordQueryCompletion(session.queryId(), primaryTable);
                    });
            return coordinator.execute(initialCtx).whenComplete((result, failure) -> {
                if (querySpan != null) querySpan.end();
            });
        } catch (RuntimeException | Error failure) {
            if (querySpan != null) querySpan.end();
            throw failure;
        }
    }

    private void recordQueryCompletion(String queryId, String tableName) {
        if (patternRecorder != null) {
            try {
                patternRecorder.record(new org.pangrova.planner.advisor.QueryPatternRecorder.QueryPattern(
                        tableName, java.util.Set.of(), java.util.Set.of(),
                        java.util.Set.of(), java.util.Set.of(),
                        false, java.time.Instant.now()));
            } catch (Exception e) {
                LOG.warn("event=pattern_record_failed queryId={} error={}", queryId, e.getMessage());
            }
        }
    }

    private static String extractFirstBaseTable(Query query) {
        var tables = query.from();
        if (tables == null || tables.isEmpty()) {
            return "unknown";
        }
        var tableRef = tables.get(0);
        if (tableRef.isDerived() || tableRef.isTableFunction()) {
            return "unknown";
        }
        return String.join(".", tableRef.name().parts());
    }

    // ── DML compilation and dispatch ──

    PlannedQuery compileCtasSource(String sql, QuerySession session) {
        var compiler = securityPolicyApplier.getCompiler().forSession(
                SessionContextConverter.toConnectorSession(session), session.publicationRevision());
        // Bind quoted generations and every set operand by relation identity, as for protected reads.
        var source = TimeTravelSqlClauses.extract(sql);
        return securityPolicyApplier.applyPolicies(
                compiler.compileForPolicyApplication(source).toPlannedQuery(), session);
    }

    /** Compiles reusable read intent through the current authenticated query authority. */
    AuthorizedRelation compileAuthorizedRelation(String sql, QuerySession session) {
        requireAuthorizedSession(session);
        return compileAuthorizedRelation(sql, session, Map.of(), Map.of());
    }

    /** Server-owned exact metadata selections use the ordinary protected compiler without catalog fallback. */
    AuthorizedRelation compileSelectedAuthorizedRelation(String sql, QuerySession session,
            Map<QualifiedTableName, ConnectorReadSelection> selections,
            Map<QualifiedTableName, SourceCatalogDeployment> metadataOnlyDeployments) {
        requireAuthorizedSession(session);
        var exact = Map.copyOf(selections);
        var metadata = Map.copyOf(metadataOnlyDeployments);
        if (!exact.keySet().containsAll(metadata.keySet())) {
            throw new IllegalArgumentException("Metadata-only deployment is outside the exact source vector");
        }
        if (exact.isEmpty() || catalogRegistry == null || !session.sourceIncrementalRanges().isEmpty()) {
            throw new IllegalArgumentException("Selected compilation requires complete physical source snapshots");
        }
        var owner = session.queryAuthority().orElseThrow(() ->
                new IllegalStateException("Selected compilation requires its live query owner"));
        try (var operation = owner.enterOperation()) {
            var deployments = selectedDeployments(session, exact.keySet(), metadata);
            var relation = compileAuthorizedRelation(sql, session, exact, metadata);
            if (!deployments.equals(selectedDeployments(session, exact.keySet(), metadata)) || owner.isClosed()) {
                throw new IllegalStateException("Selected compilation lost its current owner or catalog deployment");
            }
            return relation;
        }
    }

    /**
     * Compiles one export source together with the exact retrieval generation intents frozen by
     * the same planner identity for its non-exact retrieval hints. A source without non-exact
     * retrieval or without an owning planner carries no frozen intent and stays fail-closed.
     */
    AuthorizedSourceCompilation compileExportSource(String sql, QuerySession session,
            Map<QualifiedTableName, ConnectorReadSelection> selections,
            Map<QualifiedTableName, SourceCatalogDeployment> metadataOnlyDeployments) {
        requireAuthorizedSession(session);
        var exact = Map.copyOf(selections);
        var metadata = Map.copyOf(metadataOnlyDeployments);
        if (!exact.keySet().containsAll(metadata.keySet())) {
            throw new IllegalArgumentException("Metadata-only deployment is outside the exact source vector");
        }
        if (exact.isEmpty()) {
            if (!metadata.isEmpty()) {
                throw new IllegalArgumentException("Metadata-only deployment requires exact physical selections");
            }
            return compileProtectedRelationWithIntents(sql, session, Map.of(), Map.of());
        }
        if (catalogRegistry == null || !session.sourceIncrementalRanges().isEmpty()) {
            throw new IllegalArgumentException("Selected compilation requires complete physical source snapshots");
        }
        var owner = session.queryAuthority().orElseThrow(() ->
                new IllegalStateException("Selected compilation requires its live query owner"));
        try (var operation = owner.enterOperation()) {
            var deployments = selectedDeployments(session, exact.keySet(), metadata);
            var compiled = compileProtectedRelationWithIntents(sql, session, exact, metadata);
            if (!deployments.equals(selectedDeployments(session, exact.keySet(), metadata)) || owner.isClosed()) {
                throw new IllegalStateException("Selected compilation lost its current owner or catalog deployment");
            }
            return compiled;
        }
    }

    private AuthorizedSourceCompilation compileProtectedRelationWithIntents(String sql, QuerySession session,
            Map<QualifiedTableName, ConnectorReadSelection> selections,
            Map<QualifiedTableName, SourceCatalogDeployment> metadataOnlyDeployments) {
        var compiled = compileProtectedRelation(sql, session, selections, metadataOnlyDeployments);
        var relation = compiled.relation();
        boolean nonExact = relation.stageGraph().stages().stream()
                .flatMap(stage -> stage.serializedPlan().retrievalTopKHints().stream())
                .anyMatch(hint -> hint.kind() != org.pangrova.planner.api.enums.RetrievalKind.EXACT);
        if (!nonExact || schedulingEngine == null) {
            return new AuthorizedSourceCompilation(relation, List.of());
        }
        var intents = schedulingEngine.freezeRetrievalArtifactIntents(compiled.plan(), session,
                compiled.statement(), compiled.normalizedSql());
        return new AuthorizedSourceCompilation(relation, intents);
    }

    /** A retained Dataset has an admitted v2 declaration and a separate event-stage execution path. */
    AuthorizedRelation compileEventHistory(String sql, QuerySession session, QualifiedTableName name,
            RealtimeHistoryBase base) {
        requireAuthorizedSession(session);
        var read = base.requireAdmission();
        var owner = session.queryAuthority().orElseThrow();
        if (!session.sourceIncrementalRanges().isEmpty()
                || !name.equals(read.name()) || !session.tenantId().equals(read.tenant())
                || !session.userIdentity().principal().equals(read.principal())
                || !owner.queryId().equals(session.queryId())
                || !(read.queryPin().orElse(null) instanceof HistoryPin pin)
                || !owner.queryId().equals(pin.queryId())) {
            throw new SecurityException("Retained event compilation requires the original Dataset admission");
        }
        try (var operation = owner.enterOperation()) {
            // The issuer reopens the exact serving deployment and unrestricted SELECT at both boundaries.
            pin.verify(owner, base.selection(), read);
            var compiled = compileProtectedRelation(sql, session, Map.of(name, base.selection()),
                    Map.of(), Optional.of(base));
            if (compiled.relation().stageGraph().stages().stream()
                    .anyMatch(stage -> !stage.serializedPlan().retrievalTopKHints().isEmpty())) {
                throw new SecurityException("A metadata-only history source cannot grant retrieval intents");
            }
            pin.verify(owner, base.selection(), read);
            if (owner.isClosed()) {
                throw new SecurityException("Event source changed during Dataset compilation");
            }
            return compiled.relation();
        }
    }

    private Map<String, CatalogDeploymentIdentity> selectedDeployments(QuerySession session,
            java.util.Set<QualifiedTableName> sources, Map<QualifiedTableName, SourceCatalogDeployment> metadata) {
        var deployments = new java.util.HashMap<String, CatalogDeploymentIdentity>();
        for (var table : sources) {
            securityPolicyApplier.requireBranchRead(table.catalog(), table.schema(), table.table(), session);
            var expected = metadata.get(table);
            var descriptor = expected == null
                    ? catalogRegistry.requireVisibleDescriptor(table.catalog(), session.tenantId())
                    : catalogRegistry.requireRetainedSourceDescriptor(table.catalog(), session.tenantId());
            if (descriptor.state() != CatalogState.ACTIVE) {
                throw new IllegalStateException("Exact selected catalog is not active: " + table.catalog());
            }
            if (expected != null && (!ConnectorFormat.PAIMON.connectorId().equals(descriptor.provider())
                    || !expected.catalog().equals(table.catalog())
                    || !expected.incarnation().equals(descriptor.incarnationId())
                    || expected.revision() != descriptor.revision())) {
                throw new IllegalStateException("Exact metadata-only catalog deployment changed");
            }
            var previous = deployments.putIfAbsent(table.catalog(), descriptor.identity());
            if (previous != null && !previous.equals(descriptor.identity())) {
                throw new IllegalStateException("Exact selected catalog changed within the source vector");
            }
        }
        return deployments;
    }

    private AuthorizedRelation compileAuthorizedRelation(String sql, QuerySession session,
            Map<QualifiedTableName, ConnectorReadSelection> selections,
            Map<QualifiedTableName, SourceCatalogDeployment> metadataOnlyDeployments) {
        return compileProtectedRelation(sql, session, selections, metadataOnlyDeployments).relation();
    }

    private record ProtectedRelationCompile(AuthorizedRelation relation, PlannedQuery plan, SqlCompiler compiler,
            Statement statement, String normalizedSql) {}

    private ProtectedRelationCompile compileProtectedRelation(String sql, QuerySession session,
            Map<QualifiedTableName, ConnectorReadSelection> selections,
            Map<QualifiedTableName, SourceCatalogDeployment> metadataOnlyDeployments) {
        return compileProtectedRelation(sql, session, selections, metadataOnlyDeployments, Optional.empty());
    }

    private ProtectedRelationCompile compileProtectedRelation(String sql, QuerySession session,
            Map<QualifiedTableName, ConnectorReadSelection> selections,
            Map<QualifiedTableName, SourceCatalogDeployment> metadataOnlyDeployments,
            Optional<RealtimeHistoryBase> history) {
        var connectorSession = SessionContextConverter.toConnectorSession(session);
        if (history.isPresent()) {
            connectorSession = PlanningSnapshotSelectors.bindHistory(connectorSession,
                    session.sourceSnapshots(), history.orElseThrow());
        } else if (!selections.isEmpty()) {
            connectorSession = PlanningSnapshotSelectors.bindExactSources(connectorSession,
                    session.sourceSnapshots(), selections, metadataOnlyDeployments);
        }
        SqlCompiler compiler = securityPolicyApplier.getCompiler().forSession(connectorSession,
                session.publicationRevision());
        var parsed = TimeTravelSqlClauses.extract(sql);
        var statement = parsed.statement();
        if (!(statement instanceof org.pangrova.parser.api.ast.Query)
                && !(statement instanceof org.pangrova.parser.api.ast.SetQuery)
                && !(statement instanceof org.pangrova.parser.api.ast.CteQuery)) {
            throw new PlannerException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Reusable relational intent must be a read-only query");
        }
        var normalized = selections.isEmpty() ? extractTimeTravelFromSql(parsed, session)
                : TimeTravelExtractor.extract(parsed, session, null);
        if (!normalized.snapshotOverrides().isEmpty()) {
            throw new PlannerException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Reusable relational intent cannot override its explicit source snapshot");
        }
        var result = compiler.compileForPolicyApplication(normalized.parsedSql());
        if (result.toPlannedQuery().dmlWriteTarget().isPresent()) {
            throw new PlannerException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Reusable relational intent cannot contain a write operation");
        }
        Map<QualifiedTableName, TableReadPolicySource.MetadataScope> metadataPolicyScopes =
                new java.util.LinkedHashMap<>();
        metadataOnlyDeployments.forEach((table, deployment) -> metadataPolicyScopes.put(table,
                new TableReadPolicySource.MetadataScope(deployment, session.tenantId(),
                        selections.get(table).schemaIdentity().orElseThrow(() ->
                                new IllegalArgumentException("Exact metadata read requires physical schema identity"))
                                .tableIdentity())));
        var protectedResult = securityPolicyApplier.applyPoliciesObserved(result.toPlannedQuery(), session,
                metadataPolicyScopes);
        PlannedQuery plan = compiler.optimizeProtectedQuery(protectedResult.plan());
        if (!selections.isEmpty()) requireExactSources(plan, selections);
        byte[] bytes = plan.serializeValidated(compiler);
        var relation = new AuthorizedRelation(bytes, plan.splitSources(), plan.columnNames(),
                plan.queryOutputColumnTypeNames(), plan.effectivePlanDigest(),
                plan.isSplitIndependent(), CompiledScanSchemas.extract(bytes), protectedResult.policies(),
                plan.serializeAuthorizedStageGraph(compiler, 0));
        return new ProtectedRelationCompile(relation, plan, compiler, parsed.statement(), normalized.parsedSql().sql());
    }

    record RankedReadCompile(org.pangrova.coordinator.indexing.read.OfficialRankedReadPlan.LiveStage stage,
            SqlCompiler compiler) {}

    private RankedReadCompile prepareSearch(OfficialRankedSql request, QuerySession session) {
        requireAuthorizedSession(session);
        if (catalogRegistry == null || !session.sourceIncrementalRanges().isEmpty()) {
            throw new IllegalArgumentException("Official search requires a complete physical source");
        }
        var owner = session.queryAuthority().orElseThrow();
        var table = request.table();
        try (var operation = owner.enterOperation()) {
            var sources = java.util.Set.of(table);
            var deployments = selectedDeployments(session, sources, Map.of());
            var original = compileProtectedRelation(request.sourceSql(), session, Map.of(), Map.of());
            var relation = original.relation();
            if (relation.sources().size() != 1 || !relation.outputNames().equals(request.columns())) {
                throw new IllegalArgumentException("Ranked source differs from its declared projection");
            }
            relation.requireReadPermissions();
            var selected = relation.sources().get(0).readBinding().orElseThrow();
            var connector = SessionContextConverter.toConnectorSession(session, table.catalog(), table.schema());
            var catalog = catalogRegistry.queryCatalog(table.catalog(), connector);
            if (!(catalog.metadata() instanceof org.pangrova.connector.api.metadata.OfficialIndexPublicationMetadata
                    publication)) {
                throw new UnsupportedOperationException("Catalog has no official search fields");
            }
            var accepted = catalog.metadata().retainedPublication(connector, selected).orElseThrow();
            var descriptor = catalog.handle().getDescriptor();
            if (!accepted.tenant().equals(session.tenantId()) || !owner.queryId().equals(session.queryId())
                    || !accepted.deployment().equals(new SourceCatalogDeployment(descriptor.name(),
                            descriptor.incarnationId(), descriptor.revision()))) {
                throw new IllegalStateException("Ranked query owner or catalog differs from the original source");
            }
            var field = publication.officialIndexField(connector, selected.handle(),
                    accepted.version(), request.field());
            if (!field.specification().equals(request.specification())) {
                throw new IllegalArgumentException("Ranked search differs from the declared field profile");
            }
            if (owner.isClosed() || !deployments.equals(selectedDeployments(session, sources, Map.of()))) {
                throw new IllegalStateException("Ranked source deployment changed while resolving its original field");
            }
            return rankedStage(session, original, accepted, request.intent(field.id()));
        }
    }

    RankedReadCompile prepareOfficialRankedRead(
            String sql, QuerySession session, QualifiedTableName table, ConnectorReadSelection selected,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot accepted,
            org.pangrova.protocol.v2.LanceOfficialIndexReadIntent intent) {
        requireAuthorizedSession(session);
        if (catalogRegistry == null || !session.sourceIncrementalRanges().isEmpty()) {
            throw new IllegalArgumentException("Official ranked read requires a complete physical source snapshot");
        }
        var owner = session.queryAuthority().orElseThrow();
        try (var operation = owner.enterOperation()) {
            var visibleDeployments = selectedDeployments(session, java.util.Set.of(table), Map.of());
            if (!owner.queryId().equals(session.queryId()) || !accepted.tenant().equals(session.tenantId())) {
                throw new IllegalArgumentException("Official ranked snapshot differs from the authenticated owner");
            }
            var connectorSession = SessionContextConverter.toConnectorSession(
                    session, table.catalog(), table.schema());
            var descriptor = catalogRegistry.queryCatalog(table.catalog(), connectorSession).handle()
                    .getDescriptor();
            var deployment = new SourceCatalogDeployment(
                    descriptor.name(), descriptor.incarnationId(), descriptor.revision());
            if (!accepted.deployment().equals(deployment)) {
                throw new IllegalArgumentException("Official ranked snapshot differs from the admitted catalog");
            }
            var original = compileProtectedRelation(sql, session, Map.of(table, selected), Map.of());
            if (!visibleDeployments.equals(selectedDeployments(session, java.util.Set.of(table), Map.of()))
                    || owner.isClosed()) {
                throw new IllegalStateException("Official ranked read lost its current owner or catalog deployment");
            }
            return rankedStage(session, original, accepted, intent);
        }
    }

    private static RankedReadCompile rankedStage(QuerySession session, ProtectedRelationCompile original,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot accepted,
            org.pangrova.protocol.v2.LanceOfficialIndexReadIntent intent) {
        var topology = original.plan().fragment(1);
        if (topology.stages().size() != 1 || !topology.transfers().isEmpty() || !topology.runtimeFilters().isEmpty()) {
            throw new IllegalArgumentException("Official ranked read requires one unfiltered output stage");
        }
        var stage = org.pangrova.coordinator.indexing.read.OfficialRankedReadPlan.stage(
                session, original.relation(), accepted, intent, topology.stages().get(0).fragment());
        return new RankedReadCompile(stage, original.compiler());
    }

    private static void requireExactSources(PlannedQuery plan,
            Map<QualifiedTableName, ConnectorReadSelection> declared) {
        var found = new java.util.HashSet<QualifiedTableName>();
        for (var scan : plan.splitSources()) {
            var source = scan.relationAuthority().base();
            var expected = declared.get(source);
            if (scan.relationAuthority().relation().metadataKind().isPresent() || expected == null
                    || scan.readBinding().filter(expected::equals).isEmpty()) {
                throw new IllegalArgumentException("Compiled scan differs from the exact source vector");
            }
            found.add(source);
        }
        if (!found.equals(declared.keySet())) {
            throw new IllegalArgumentException("Compiled relation differs from the exact authenticated source set");
        }
    }

    private static void requireAuthorizedSession(QuerySession session) {
        if (session == null || session.userIdentity() == null
                || session.tenantId() == null || session.tenantId().isBlank()) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Protected compilation requires an authenticated tenant context");
        }
    }

    /** Compiles a DML override that cannot be represented by the ordinary AST route. */
    private CompletionStage<DispatchResult> startDmlSql(QueryStateMachine sm, String sql,
            QuerySession session, String writeModeOverride) {
        SqlCompiler compiler = securityPolicyApplier.getCompiler().forSession(
                org.pangrova.coordinator.query.session.SessionContextConverter.toConnectorSession(session),
                session.publicationRevision());
        var observed = securityPolicyApplier.applyPoliciesObserved(compiler.compileToPlannedQuery(sql), session);
        PlannedQuery plan = observed.plan();
        LOG.info("event=dml_plan_dump sql_preview={} plan=\n{}",
                sql.length() > SQL_PREVIEW_LIMIT ? sql.substring(0, SQL_PREVIEW_LIMIT) + "..." : sql,
                plan.planExplanation());
        Statement statement = compiler.parseToAst(sql);
        if (statement instanceof MergeStatement merge) {
            plan = plan.withOriginalMergeActions(merge);
            observed = new SecurityPolicyApplier.ObservedPlan(plan, observed.policies());
        }
        DispatchQueryContext ctx = new DispatchQueryContext(Map.of(), sql, compiler);
        ctx = enrichWithDmlWriteContext(plan, ctx);
        ctx = withWriteObservation(ctx, WritePolicyObservation.capture(observed, compiler, statement));
        if (writeModeOverride != null && ctx.dmlWriteContext().isPresent()) {
            if (plan.usesStableRowUpdate() || (matchedDelete(plan) && !"DELETE".equals(writeModeOverride))
                    || (orderedMerge(ctx) && !"MERGE".equals(writeModeOverride))) {
                throw new IllegalArgumentException("Original row mutations cannot use a copy-on-write output");
            }
            ctx = ctx.withDmlWriteContext(new DmlWriteContext(
                    ctx.dmlWriteContext().get().targetTable(), writeModeOverride,
                    ctx.dmlWriteContext().get().partitionSpec(), ctx.dmlWriteContext().get().policyObservation(),
                    ctx.dmlWriteContext().get().deleteMutationMode(), ctx.dmlWriteContext().get().mergeMutationMode()));
        }
        return schedulingEngine.startQuery(sm, session, plan, ctx, statement);
    }

    /**
     * Compiles a pre-parsed DML Statement and dispatches the resulting plan to
     * native workers, bypassing both StatementDispatchPhase and the SQL string
     * round-trip.
     */
    CompletionStage<DispatchResult> startDmlStatement(QueryStateMachine sm,
            org.pangrova.parser.api.ast.Statement stmt, QuerySession session) {
        return startDmlStatement(sm, stmt, session, java.util.Optional.empty());
    }

    CompletionStage<DispatchResult> startDmlStatement(QueryStateMachine sm, Statement stmt, QuerySession session,
            java.util.Optional<MaterializationInsertAdmission> materialization) {
        if (materialization.isPresent()
                && !(stmt instanceof org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement insert
                        && !insert.overwrite())) {
            throw new IllegalArgumentException("Qualified materialization requires a plain protected INSERT SELECT");
        }
        var slice = BlobSliceInsert.bind(stmt);
        if (slice.isPresent()) {
            if (materialization.isPresent() || session.internalMaterializationExecution()
                    || session.stageImportWrite().isPresent()) {
                throw new IllegalArgumentException("BLOB_SLICE requires a client INSERT");
            }
            var request = slice.orElseThrow();
            var target = org.pangrova.query.statement.StatementTableTargets.resolve(stmt, session);
            // Compile the actual transformed literal INSERT and authorize the target before
            // consulting its exact current write profile or resolving any retained source.
            SqlCompiler compiler = securityPolicyApplier.getCompiler().forSession(
                    SessionContextConverter.toConnectorSession(session), session.publicationRevision());
            var prepared = compileProtectedDml(securityPolicyApplier, compiler, request.statement(), session);
            var write = prepared.context().dmlWriteContext().orElseThrow();
            if (!target.equals(write.targetTable()) || !"INSERT".equals(write.writeMode())) {
                throw new IllegalArgumentException("BLOB_SLICE target differs from the protected INSERT");
            }
            var limits = requireRetainedInputTarget(session, target, true).orElseThrow(() ->
                    new IllegalArgumentException("Target does not admit managed media input"));
            var singleton = new org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits(1,
                    limits.maximumObjectBytes(), limits.maximumTotalBytes(), limits.maximumObjects());
            if (request.file().isPresent()) {
                return startOriginalInputInsert(sm, request.statement(), session, new OriginalInputInsertAdmission(
                        session.queryId(), session.tenantId(), target, singleton), java.util.Optional.empty(),
                        request.file(), Optional.of(prepared));
            }
            return startOriginalInputInsert(sm, request.statement(), session, new OriginalInputInsertAdmission(
                    session.queryId(), session.tenantId(), target, singleton, request.slice().orElseThrow()),
                    Optional.empty(), Optional.empty(), Optional.of(prepared));
        }
        SqlCompiler compiler = securityPolicyApplier.getCompiler().forSession(
                org.pangrova.coordinator.query.session.SessionContextConverter.toConnectorSession(session),
                session.publicationRevision());

        var prepared = compileProtectedDml(securityPolicyApplier, compiler, stmt, session);
        // Existing COW MERGE retains its original single-write lowering and supported action set.
        if (stmt instanceof MergeStatement merge && !orderedMerge(prepared.context())
                && !prepared.plan().usesStableRowUpdate()) {
            boolean hasUpdate = merge.clauses().stream().anyMatch(
                    c -> c instanceof MergeStatement.MergeClause.WhenMatchedUpdate);
            boolean hasDelete = merge.clauses().stream().anyMatch(
                    c -> c instanceof MergeStatement.MergeClause.WhenMatchedDelete);
            boolean hasInsert = merge.clauses().stream().anyMatch(
                    c -> c instanceof MergeStatement.MergeClause.WhenNotMatchedInsert);
            if (hasDelete && (hasUpdate || hasInsert)) {
                throw new PlannerException(
                        PangrovaErrorCode.NATIVE_UNSUPPORTED_PLAN,
                        "MERGE with DELETE and another action cannot be represented "
                                + "as one atomic native write");
            }
            if (hasUpdate || hasDelete) {
                String sql = new org.pangrova.parser.format.AstPrinter().print(merge);
                return startDmlSql(sm, sql, session, "OVERWRITE");
            }
        }

        return schedulingEngine.startQuery(sm, session, prepared.plan(), prepared.context(), stmt,
                materialization.map(admission -> admission.prepare(session, prepared.plan(), compiler)));
    }

    CompletionStage<DispatchResult> startRealtimeCreate(QueryStateMachine state, QuerySession session,
            org.pangrova.coordinator.query.statement.OriginalRealtimeEventCreate admission) {
        if (session.queryAuthority().orElseThrow() != state.connectorAuthority()) {
            throw new IllegalStateException("Realtime event CREATE requires its original query state");
        }
        state.bindOriginalInputDefinition(admission.inputDefinition(session));
        var compiler = securityPolicyApplier.getCompiler().forSession(
                org.pangrova.coordinator.query.session.SessionContextConverter.toConnectorSession(session),
                session.publicationRevision());
        var statement = admission.emptyWrite();
        var prepared = compileProtectedDml(securityPolicyApplier, compiler, statement, session);
        var context = prepared.context().withDmlWriteContext(prepared.context().dmlWriteContext().orElseThrow()
                .withRealtimeCreate(admission));
        return schedulingEngine.startQuery(state, session, prepared.plan(), context, statement);
    }

    CompletionStage<DispatchResult> startOriginalInputInsert(QueryStateMachine sm, Statement stmt,
            QuerySession session, OriginalInputInsertAdmission admission) {
        return startOriginalInputInsert(sm, stmt, session, admission, java.util.Optional.empty());
    }

    CompletionStage<DispatchResult> startOriginalInputInsert(QueryStateMachine sm, Statement stmt,
            QuerySession session, OriginalInputInsertAdmission admission,
            java.util.Optional<RetainedStageFileInsert> fileSource) {
        return startOriginalInputInsert(sm, stmt, session, admission, fileSource, Optional.empty(), Optional.empty());
    }

    private CompletionStage<DispatchResult> startOriginalInputInsert(QueryStateMachine sm, Statement stmt,
            QuerySession session, OriginalInputInsertAdmission admission,
            java.util.Optional<RetainedStageFileInsert> fileSource,
            java.util.Optional<BlobSliceInsert.StageFile> sqlFile, Optional<ProtectedDml> protectedPlan) {
        boolean file = fileSource.isPresent() || sqlFile.isPresent();
        if (admission.resolvedFile().isPresent() || (fileSource.isPresent() && sqlFile.isPresent())
                || (file && (admission.mediaCell().isPresent() || !sm.hasJournalOwnership()
                || sm.journalGrant() == null || !session.queryId().equals(sm.journalGrant().executionId())
                || admission.limits().maximumRows() != 1 || originalInitialOssTarget(session, admission)
                || session.queryAuthority().orElseThrow() != sm.connectorAuthority()))) {
            throw new IllegalArgumentException("Retained FILE requires a fresh single-row host resolution");
        }
        if (!(stmt instanceof org.pangrova.parser.api.ast.InsertStatement)
                && !(stmt instanceof org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement insert
                        && !insert.overwrite())) {
            throw new IllegalArgumentException("Original input admission requires a plain INSERT");
        }
        if (originalInitialOssTarget(session, admission)) {
            if (!admission.executionId().equals(session.queryId()) || !admission.tenantId().equals(session.tenantId())
                    || session.queryAuthority().orElseThrow() != sm.connectorAuthority()) {
                throw new IllegalArgumentException("Original input definition requires its actual trusted query");
            }
            sm.bindOriginalInputDefinition(new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(
                    admission.executionId(), admission.tenantId(), admission.target()));
        }
        var prepared = protectedPlan.orElseGet(() -> {
            SqlCompiler compiler = securityPolicyApplier.getCompiler().forSession(
                    SessionContextConverter.toConnectorSession(session), session.publicationRevision());
            return compileProtectedDml(securityPolicyApplier, compiler, stmt, session);
        });
        if (admission.mediaCell().isEmpty() && !file) {
            return schedulingEngine.startQuery(sm, session, prepared.plan(), prepared.context(), stmt,
                    java.util.Optional.empty(), java.util.Optional.of(admission));
        }
        // The reference is never a caller-supplied read authority. Compile the
        // actual untransformed SELECT under the same current write query before
        // adding its ordinary deferred RAW_READ obligation to the write receipt.
        if (admission.resolvedMedia().isPresent()) {
            throw new IllegalArgumentException("Original retained media must resolve in the current host");
        }
        var compiledWrite = prepared.context().dmlWriteContext().orElseThrow();
        admission.requireTarget(session, compiledWrite.targetTable(), compiledWrite.writeMode(),
                compiledWrite.partitionSpec());
        var observation = compiledWrite.policyObservation().orElseThrow();
        if (!observation.reads().isEmpty() || observation.declaration().hasGeneratedColumns()) {
            throw new IllegalArgumentException("Original retained media requires a singleton literal-row INSERT");
        }
        // Both public and private retained inputs must prove the destination's actual
        // existing typed source and current role before opening or pinning their source.
        requireRetainedInputTarget(session, admission.target(), false);
        OriginalInputInsertAdmission resolved;
        org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission permission;
        if (sqlFile.isPresent()) {
            var copy = resolveManagedFile(session, stmt, admission.target(), sqlFile.orElseThrow());
            permission = copy.permission();
            resolved = admission.withResolvedFile(copy.file());
        } else if (fileSource.isPresent()) {
            var source = fileSource.orElseThrow();
            try (var operation = session.queryAuthority().orElseThrow().enterOperation()) {
                if (!fileInsertTarget(session, stmt, admission.target(), source.table()).equals(source.destination())) {
                    throw new IllegalArgumentException("Retained FILE must replace the selected Blob column only");
                }
                var read = authorizeRetainedStageFile(session, source.table(), source.selection(), source.row());
                permission = retainedColumn(read.permission(), source.row().field());
                resolved = admission.withResolvedFile(source.pin(read.catalog()));
            }
        } else {
            var original = resolveRetainedMedia(sm, session, admission);
            resolved = admission.withResolvedMedia(original.input());
            permission = original.permission();
        }
        if (file) {
            var target = admission.target();
            var connector = SessionContextConverter.toConnectorSession(session, target.catalog(), target.schema());
            schedulingEngine.originalManagedWriter().orElseThrow()
                    .bindRetainedFile(session, connector, target, resolved.resolvedFile().orElseThrow());
        }
        var reads = new WritePolicyObservation(java.util.List.of(permission), observation.writePrivileges(),
                observation.declaration());
        return schedulingEngine.startQuery(sm, session, prepared.plan(),
                withWriteObservation(prepared.context(), reads), stmt, java.util.Optional.empty(),
                java.util.Optional.of(resolved));
    }

    private Optional<org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits> requireRetainedInputTarget(
            QuerySession session, QualifiedTableName target, boolean publicLimits) {
        var connector = SessionContextConverter.toConnectorSession(session, target.catalog(), target.schema());
        var managed=schedulingEngine.originalManagedWriter().flatMap(writer->writer.originalMediaTarget(session,connector,target));
        if(managed.isPresent()){
            var limits=managed.orElseThrow().limits();
            return publicLimits?Optional.of(limits):Optional.empty();
        }
        if (catalogRegistry == null) throw new SecurityException("Retained input writer is unavailable");
        var metadata = catalogRegistry.queryCatalog(target.catalog(), connector).metadata();
        var table = org.pangrova.metadata.resolution.ConnectorTableLookup.requireTableHandle(
                metadata, connector, target);
        return requireRetainedInputTarget(metadata, connector, table, publicLimits);
    }

    static Optional<org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits> requireRetainedInputTarget(
            org.pangrova.connector.api.metadata.ConnectorMetadata metadata,
            org.pangrova.connector.api.session.ConnectorSession session,
            org.pangrova.connector.api.metadata.table.ConnectorTableHandle table, boolean publicLimits) {
        metadata.requireOriginalInputWriteQualification(session, table, true);
        return publicLimits ? metadata.sqlOriginalInputLimits(session, table) : Optional.empty();
    }

    private record ManagedFileCopy(org.pangrova.protocol.catalog.OriginalRetainedFile file,
            org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission permission) {}

    private ManagedFileCopy resolveManagedFile(QuerySession session, Statement statement, QualifiedTableName target,
            BlobSliceInsert.StageFile request) {
        var source = request.source();
        try (var operation = session.queryAuthority().orElseThrow().enterOperation()) {
            var destination = fileInsertTarget(session, statement, target, source);
            var original = schedulingEngine.originalManagedWriter().orElseThrow()
                    .retainedFileSource(session, source, request.version(), request.field());
            var deployment = original.descriptor();
            if (nativeReadReceipts == null || !ConnectorFormat.LANCE.connectorId().equals(deployment.provider())
                    || !deployment.properties().getOrDefault("warehouse", "").startsWith("s3://")
                    || request.ordinal() != BlobSliceInsert.retainedFileOrdinal(statement)) {
                throw new IllegalArgumentException("Managed FILE requires an exact original S3 Lance source");
            }
            var table = new org.pangrova.connector.api.metadata.table.SchemaTableName(source.schema(), source.table());
            var selected = original.selection();
            var snapshot = original.snapshot();
            if (!snapshot.tenant().equals(session.tenantId()) || snapshot.version() != request.version()
                    || !snapshot.deployment().equals(deployment.sourceDeclaration().deployment())
                    || snapshot.exactRevisionScopeSha256().isEmpty()
                    || selected.declaration().metadata().fileColumns().stream().noneMatch(
                            field -> field.columnName().equals(request.field()) && field.storage()
                                    == org.pangrova.connector.api.enums.FileColumnStorageMode.MANAGED)) {
                throw new org.pangrova.security.api.exception.AccessDeniedException(
                        "Managed FILE requires its exact authorized version and field");
            }
            // Do not disclose even whether a publication UUID exists until the protected field read succeeds.
            var permission = retainedColumn(authorizeFileRead(session, source, selected,
                    request.version(), request.field()), request.field());
            var key = new org.pangrova.connector.api.metadata.SourceTableKey(session.tenantId(), table);
            var binding = org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(deployment);
            var file = nativeReadReceipts.pinManagedFile(session, key, snapshot, request.field(),
                    request.publicationId(), binding, destination);
            return new ManagedFileCopy(file, permission);
        }
    }

    private String fileInsertTarget(QuerySession session, Statement stmt, QualifiedTableName target,
            QualifiedTableName source) {
        int ordinal = BlobSliceInsert.retainedFileOrdinal(stmt);
        var connector = SessionContextConverter.toConnectorSession(session, target.catalog(), target.schema());
        var parent = schedulingEngine.originalManagedWriter().orElseThrow()
                .originalMediaTarget(session, connector, target).orElseThrow();
        var deployment = parent.descriptor();
        if (!ConnectorFormat.LANCE.connectorId().equals(deployment.provider()) || target.equals(source)
                || !deployment.properties().getOrDefault("warehouse", "").startsWith("s3://")) {
            throw new IllegalArgumentException("Retained FILE requires a separate managed S3 Lance target");
        }
        var columns = parent.selection().declaration().metadata().columns();
        if (ordinal >= columns.size()) {
            throw new IllegalArgumentException("Retained FILE requires a valid destination column");
        }
        return columns.get(ordinal);
    }

    private boolean originalInitialOssTarget(QuerySession session, OriginalInputInsertAdmission admission) {
        if (catalogRegistry == null) return false;
        var deployment = catalogRegistry.requireVisibleDescriptor(admission.target().catalog(), session.tenantId());
        return ConnectorFormat.LANCE.connectorId().equals(deployment.provider())
                && deployment.properties().getOrDefault("warehouse", "").startsWith("oss://");
    }

    private record RetainedMedia(
            org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput input,
            org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission permission) {}

    private RetainedMedia resolveRetainedMedia(QueryStateMachine sm, QuerySession session, OriginalInputInsertAdmission admission) {
        var source = admission.target();
        var cell = admission.mediaCell().orElseThrow();
        if (!admission.executionId().equals(session.queryId()) || !admission.tenantId().equals(session.tenantId())
                || nativeReadReceipts == null || catalogRegistry == null) {
            throw new IllegalArgumentException("Original media requires its actual current admitted query");
        }
        var table = new org.pangrova.connector.api.metadata.table.SchemaTableName(source.schema(), source.table());
        var connector = org.pangrova.coordinator.query.session.SessionContextConverter
                .toConnectorSession(session, source.catalog(), source.schema());
        var managed=schedulingEngine.originalManagedWriter().flatMap(writer->writer.originalMediaTarget(session,connector,source));
        if(managed.isPresent()){
            var exact=managed.orElseThrow();
            var permission=authorizeBlobRead(session,source,exact.selection(),exact.version(),cell.column());
            // Only after the real compiled column policy, acquire its independent Meta reader.
            return new RetainedMedia(exact.read(sm,cell),retainedColumn(permission,cell.column()));
        }
        // Retain the actual catalog metadata owner so its normal terminal
        // cleanup owns the original successfully joined media hold.
        var queryCatalog = catalogRegistry.queryCatalog(source.catalog(), connector);
        var catalog = queryCatalog.handle();
        var metadata = queryCatalog.metadata();
        var handle = metadata.getTableHandle(connector, table);
        boolean oss = originalInitialOssTarget(session, admission);
        var original = oss ? metadata.originalRetainedMediaSelection(connector, handle).orElseThrow() : null;
        var selected = oss ? original.selection() : metadata.bindRead(connector, handle);
        var snapshot = oss ? original.snapshot() : metadata.retainedPublication(connector, selected).orElseThrow(() ->
                new IllegalArgumentException("Original media requires the current accepted parent"));
        var protectedRead = authorizeBlobRead(session, source, selected, snapshot.version(), cell.column());
        if (cell instanceof org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobSlice slice) {
            var columns = metadata.getTableMetadata(connector, selected.handle()).columns();
            if (oss || snapshot.version() != slice.version() || slice.ordinal() >= columns.size()
                    || !columns.get(slice.ordinal()).equals(slice.column())
                    || !selected.handle().supportsBlobWindow(slice.column(), slice.stableRowId())) {
                throw new IllegalArgumentException("BLOB_SLICE differs from the exact current target and field");
            }
        }
        var identity = selected.schemaIdentity().map(field -> field.tableIdentity())
                .or(selected.handle()::tableIdentity).orElseThrow();
        var pin = org.pangrova.connector.api.index.SnapshotPinOwner.forOriginalRetainedMedia(session.queryId());
        var port = nativeReadReceipts.forCatalog(catalog.getDescriptor()).orElseThrow();
        var key = new org.pangrova.connector.api.metadata.SourceTableKey(session.tenantId(), table);
        if (oss && !(cell instanceof org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.RetainedMediaCell)) {
            throw new IllegalArgumentException("OSS retained media requires an exact trusted selection");
        }
        var input = port.originalRetainedExtentMedia(connector, key, pin, snapshot, cell, identity);
        return new RetainedMedia(input, retainedColumn(protectedRead, cell.column()));
    }

    private static org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission retainedColumn(
            org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission protectedRead,
            String column) {
        return new org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission(
                protectedRead.table(), java.util.Set.of(column), protectedRead.privilege(), protectedRead.readMode(),
                new org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot(
                        protectedRead.observedPolicy().rowFilter(), java.util.Map.of(column,
                                protectedRead.observedPolicy().columnMasks().get(column))));
    }

    record AuthorizedFile(org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission permission,
            org.pangrova.protocol.v2.CatalogExecutionBinding catalog) {}

    AuthorizedFile authorizeRetainedStageFile(
            QuerySession session, QualifiedTableName source,
            ConnectorReadSelection selected, org.pangrova.protocol.catalog.StageFileSnapshotAuthority.Selection file) {
        if (!session.queryId().equals(file.owner().executionId()) || !session.tenantId().equals(file.key().tenant())
                || !source.catalog().equals(file.snapshot().deployment().catalog())
                || !source.schema().equals(file.key().table().schema())
                || !source.table().equals(file.key().table().table())) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Retained FILE requires the original query and table");
        }
        var original = schedulingEngine.originalManagedWriter().orElseThrow()
                .retainedFileSource(session, source, file.snapshot().version(), file.field());
        var actual = original.snapshot();
        var current = original.selection();
        if (!org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(actual)
                    .equals(org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(file.snapshot()))
                || !actual.tableId().equals(file.snapshot().tableId())
                || !actual.deployment().equals(file.snapshot().deployment())
                || !actual.tenant().equals(file.key().tenant())
                || actual.generation() != file.snapshot().generation()
                || !actual.datasetUri().equals(file.snapshot().datasetUri())
                || !actual.exactRevisionScopeSha256().equals(file.snapshot().exactRevisionScopeSha256())
                || actual.manifestSize() != file.snapshot().manifestSize()
                || !actual.namingScheme().equals(file.snapshot().namingScheme())
                || actual.acceptedOriginRevision() != file.snapshot().acceptedOriginRevision()
                || !current.snapshotId().equals(selected.snapshotId())
                || !current.sourceIdentity().equals(selected.sourceIdentity())
                || !current.declaration().equals(selected.declaration())
                || current.declaration().metadata().fileColumns().stream().noneMatch(
                        field -> field.columnName().equals(file.field()) && field.storage()
                                == org.pangrova.connector.api.enums.FileColumnStorageMode.MANAGED)) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Retained FILE requires an original managed FILE column on the selected snapshot");
        }
        return new AuthorizedFile(authorizeFileRead(session, source, current, actual.version(), file.field()),
                org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(original.descriptor()));
    }

    org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission authorizeBlobRead(
            QuerySession session, QualifiedTableName source, ConnectorReadSelection selected, long version,
            String column) {
        var relation = compileSelectedAuthorizedRelation(
                "SELECT " + quoted(column) + " FROM " + quoted(source.catalog()) + "."
                        + quoted(source.schema()) + "." + quoted(source.table()),
                session.withSourceSnapshots(java.util.Map.of(PlanningSnapshotSelectors.tableKey(
                        source.catalog(), source.schema(), source.table()), version)),
                java.util.Map.of(source, selected), java.util.Map.of());
        return untransformedColumn(relation, source, column);
    }

    private org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission authorizeFileRead(
            QuerySession session, QualifiedTableName source, ConnectorReadSelection selected, long version, String column) {
        requireAuthorizedSession(session);
        var owner = session.queryAuthority().orElseThrow();
        if (!(selected.handle() instanceof org.pangrova.connector.api.metadata.SelectedTableRead.RetainedFilePin pin)
                || !pin.queryId().equals(owner.queryId()) || !pin.column().equals(column)
                || !session.sourceIncrementalRanges().isEmpty()) {
            throw new SecurityException("Expected the original managed FILE read");
        }
        try (var operation = owner.enterOperation()) {
            var selectedSession = session.withSourceSnapshots(Map.of(PlanningSnapshotSelectors.tableKey(
                    source.catalog(), source.schema(), source.table()), version));
            var result = compileProtectedRelation("SELECT " + quoted(column) + " FROM " + quoted(source.catalog())
                    + "." + quoted(source.schema()) + "." + quoted(source.table()),
                    selectedSession, Map.of(source, selected), Map.of());
            if (owner.isClosed()) throw new SecurityException("Closed FILE query");
            return untransformedColumn(result.relation(), source, column);
        }
    }

    private static org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission untransformedColumn(
            AuthorizedRelation relation, QualifiedTableName source, String column) {
        var permissions = relation.requireReadPermissions();
        if (permissions.size() != 1 || !permissions.get(0).table().equals(source)
                || !permissions.get(0).columns().contains(column)
                || permissions.get(0).observedPolicy().rowFilter().isPresent()
                || permissions.get(0).observedPolicy().columnMasks().values().stream()
                        .anyMatch(java.util.Optional::isPresent)) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Reading retained media requires the actual untransformed SELECT");
        }
        return permissions.get(0);
    }

    private static String quoted(String component) {
        String quote = String.valueOf('"');
        return quote + component.replace(quote, quote + quote) + quote;
    }

    record ProtectedDml(PlannedQuery plan, DispatchQueryContext context) {}

    /** Single protected DML compilation used at real dispatch and before obtaining an output reservation. */
    static ProtectedDml compileProtectedDml(SecurityPolicyApplier security, SqlCompiler compiler,
            Statement stmt, QuerySession session) {
        var observed = security.applyPoliciesObserved(compiler.compileStatementToPlannedQuery(stmt), session);
        PlannedQuery plan = observed.plan();
        PinnedEmptySourceRead.verifyEmptySources(session, plan);
        if (stmt instanceof MergeStatement merge) {
            plan = plan.withOriginalMergeActions(merge);
            observed = new SecurityPolicyApplier.ObservedPlan(plan, observed.policies());
        }
        String sqlForRetry = new org.pangrova.parser.format.AstPrinter().print(stmt);
        DispatchQueryContext ctx = new DispatchQueryContext(session.sourceSnapshots(), sqlForRetry, compiler);
        ctx = enrichWithDmlWriteContext(plan, ctx);
        ctx = withWriteObservation(ctx, WritePolicyObservation.capture(observed, compiler, stmt));
        ctx = adjustNativeDmlWriteMode(stmt, ctx, plan);
        return new ProtectedDml(plan, ctx);
    }

    private static DispatchQueryContext adjustNativeDmlWriteMode(
            org.pangrova.parser.api.ast.Statement stmt, DispatchQueryContext ctx, PlannedQuery plan) {
        if (ctx.dmlWriteContext().isEmpty()) {
            return ctx;
        }
        if (stmt instanceof MergeStatement merge) {
            return orderedMerge(ctx) || plan.usesStableRowUpdate() ? ctx : withMergeWriteMode(merge, ctx);
        }
        if (stmt instanceof DeleteStatement) {
            return withWriteMode(ctx, matchedDelete(plan) ? "DELETE" : "OVERWRITE");
        }
        if (stmt instanceof org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement iss
                && iss.overwrite()) {
            return withWriteMode(ctx, "OVERWRITE");
        }
        if (stmt instanceof org.pangrova.parser.api.ast.statement.dml.InsertOverwriteStatement overwrite) {
            return withWriteModeAndPartitions(
                    ctx, "OVERWRITE", staticPartitionSpec(overwrite));
        }
        return ctx;
    }

    private static boolean matchedDelete(PlannedQuery plan) {
        return plan.dmlWriteTarget().filter(target -> target.operation()
                == org.pangrova.planner.enums.PlannedDmlOperation.DELETE)
                .map(target -> target.deleteMutationMode().selectsMatches())
                .orElse(false);
    }

    private static boolean orderedMerge(DispatchQueryContext ctx) {
        return ctx.dmlWriteContext().map(write -> write.mergeMutationMode()
                == MergeMutationMode.ORDERED_ACTIONS)
                .orElse(false);
    }

    private static DispatchQueryContext withMergeWriteMode(
            MergeStatement merge, DispatchQueryContext ctx) {
        boolean hasWhenMatched = merge.clauses().stream().anyMatch(
                c -> c instanceof MergeStatement.MergeClause.WhenMatchedUpdate
                  || c instanceof MergeStatement.MergeClause.WhenMatchedDelete);
        return withWriteMode(ctx, hasWhenMatched ? "OVERWRITE" : "INSERT");
    }

    private static DispatchQueryContext withWriteMode(
            DispatchQueryContext ctx, String writeMode) {
        return ctx.withDmlWriteContext(new DmlWriteContext(
                ctx.dmlWriteContext().get().targetTable(), writeMode,
                ctx.dmlWriteContext().get().partitionSpec(), ctx.dmlWriteContext().get().policyObservation(),
                    ctx.dmlWriteContext().get().deleteMutationMode(), ctx.dmlWriteContext().get().mergeMutationMode()));
    }

    private static DispatchQueryContext withWriteModeAndPartitions(
            DispatchQueryContext ctx, String writeMode, List<String> partitionSpec) {
        return ctx.withDmlWriteContext(new DmlWriteContext(
                ctx.dmlWriteContext().get().targetTable(), writeMode, partitionSpec,
                ctx.dmlWriteContext().get().policyObservation(), ctx.dmlWriteContext().get().deleteMutationMode(),
                ctx.dmlWriteContext().get().mergeMutationMode()));
    }

    private static DispatchQueryContext withWriteObservation(
            DispatchQueryContext ctx, WritePolicyObservation observation) {
        var write = ctx.dmlWriteContext().orElseThrow(() ->
                new IllegalStateException("Compiled mutation lacks a write target"));
        return ctx.withDmlWriteContext(new DmlWriteContext(write.targetTable(), write.writeMode(),
                write.partitionSpec(), Optional.of(observation),
                write.deleteMutationMode(), write.mergeMutationMode()));
    }

    private static List<String> staticPartitionSpec(
            org.pangrova.parser.api.ast.statement.dml.InsertOverwriteStatement statement) {
        return statement.partitionSpec().stream()
                .flatMap(spec -> spec.entrySet().stream())
                .sorted(java.util.Map.Entry.comparingByKey())
                .map(entry -> entry.getKey() + "=" + partitionValue(entry.getValue()))
                .toList();
    }

    private static String partitionValue(org.pangrova.parser.api.ast.Literal literal) {
        org.pangrova.parser.api.ast.LiteralValue value = literal.value();
        if (value instanceof org.pangrova.parser.api.ast.LiteralValue.IntegerValue integer) {
            return Long.toString(integer.value());
        }
        if (value instanceof org.pangrova.parser.api.ast.LiteralValue.DecimalValue decimal) {
            return decimal.value().toPlainString();
        }
        if (value instanceof org.pangrova.parser.api.ast.LiteralValue.StringValue string) {
            return string.value();
        }
        if (value instanceof org.pangrova.parser.api.ast.LiteralValue.BooleanValue bool) {
            return Boolean.toString(bool.value());
        }
        return temporalPartitionValue(value);
    }

    private static String temporalPartitionValue(org.pangrova.parser.api.ast.LiteralValue value) {
        if (value instanceof org.pangrova.parser.api.ast.LiteralValue.DateValue date) {
            return date.value();
        }
        if (value instanceof org.pangrova.parser.api.ast.LiteralValue.TimestampValue timestamp) {
            return timestamp.value();
        }
        if (value instanceof org.pangrova.parser.api.ast.LiteralValue.TimestampWithTimeZoneValue timestamp) {
            return timestamp.value();
        }
        if (value instanceof org.pangrova.parser.api.ast.LiteralValue.NullValue) {
            throw new IllegalArgumentException(
                    "Static overwrite partition value must not be NULL");
        }
        throw new IllegalArgumentException(
                "Unsupported static overwrite partition literal: " + value.getClass().getSimpleName());
    }

    // ── Internal helpers ──

    SqlCompiler getCompiler() {
        return securityPolicyApplier.getCompiler();
    }

    private CompletionStage<DispatchResult> executeDistributedDispatch(QueryExecutionContext ctx) {
        return schedulingEngine.startQuery(
                ctx.stateMachine(), ctx.session(), ctx.compiledPlan(),
                new DispatchQueryContext(ctx.snapshotOverrides(), ctx.sql(), ctx.compiler(),
                        ctx.preOptColumnNames(), ctx.observedPolicies()),
                ctx.parsedSql() == null ? null : ctx.parsedSql().statement());
    }

    private CompilationPhase.TimeTravelResult extractTimeTravelFromSql(
            Analysis parsed, QuerySession context) {
        var expanded = viewExpander.expand(parsed, context, (reference, name) -> {
            if (TimeTravelExtractor.hasNamedSelection(reference.table(), name, context)) {
                rejectExternalNamedReference(context, name);
            }
        });
        return TimeTravelExtractor.extract(expanded, context,
                (catalog, schema, table, refType, refName) -> resolveRefSnapshot(
                        context, catalog, schema, table, refType, refName));
    }

    private Optional<TimeTravelExtractor.ResolvedReference> resolveRefSnapshot(
            QuerySession context,
            String catalog, String schema, String table,
            String refType, String refName) {
        if (catalogRegistry == null) {
            return Optional.empty();
        }
        String selectedCatalog = canonicalName(catalog, catalogRegistry.listCatalogNames());
        if (selectedCatalog == null) {
            return Optional.empty();
        }
        securityPolicyApplier.requireBranchRead(selectedCatalog, schema, table, context);
        catalogRegistry.requireVisibleDescriptor(selectedCatalog, context.tenantId());
        var session = org.pangrova.coordinator.query.session.SessionContextConverter.toConnectorSession(
                context, selectedCatalog, schema);
        rejectExternalNamedReference(context, new QualifiedTableName(selectedCatalog, schema, table));
        var metadata = catalogRegistry.metadataForQuery(selectedCatalog, session);
        boolean exactLookup = metadata.supportsExactTableNameLookup()
                && schema.indexOf('.') < 0 && table.indexOf('$') < 0;
        if (exactLookup) {
            var discovery = metadata.discoverRead(session, new SchemaTableName(schema, table));
            if (discovery != null) {
                return selectReference(new QualifiedTableName(selectedCatalog, schema, table),
                        discovery, refType, refName);
            }
        }
        String selectedSchema = canonicalName(schema, metadata.listSchemaNames(session));
        if (selectedSchema == null) return Optional.empty();
        session = org.pangrova.coordinator.query.session.SessionContextConverter.toConnectorSession(
                context, selectedCatalog, selectedSchema);
        String selectedTable = canonicalName(table, metadata.listTables(session, java.util.Optional.of(selectedSchema))
                .stream().map(SchemaTableName::table).toList());
        if (selectedTable == null) return Optional.empty();
        var tableName = new SchemaTableName(selectedSchema, selectedTable);
        var qualified = new QualifiedTableName(selectedCatalog, selectedSchema, selectedTable);
        if (exactLookup) {
            var discovery = metadata.discoverRead(session, tableName);
            return discovery == null ? Optional.empty() : selectReference(qualified, discovery, refType, refName);
        }
        var snapshot = metadata.resolveRefSnapshotId(session, tableName, refType, refName);
        return snapshot.isEmpty() ? Optional.empty() : Optional.of(
                new TimeTravelExtractor.ResolvedReference(snapshot.getAsLong(), qualified, Optional.empty()));
    }

    private void rejectExternalNamedReference(QuerySession context, QualifiedTableName name) {
        if (catalogRegistry == null) return;
        String catalog = canonicalName(name.catalog(), catalogRegistry.listCatalogNames());
        if (catalog == null) return;
        var exact = new QualifiedTableName(catalog, name.schema(), name.table());
        var original = org.pangrova.coordinator.query.session.SessionContextConverter.toConnectorSession(
                context, catalog, exact.schema());
        if (catalogRegistry.externalIcebergHint(exact, original,
                (caller, target) -> {
                    if (!exact.equals(target) || caller.getQueryAuthority().orElse(null)
                            != original.getQueryAuthority().orElse(null)) {
                        throw new SecurityException("External reference differs from its original SELECT");
                    }
                    securityPolicyApplier.requireBranchRead(catalog, exact.schema(), exact.table(), context);
                }).isPresent()) {
            throw new PlannerException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "External Iceberg does not support named references; use its frozen snapshot ID");
        }
    }

    private static Optional<TimeTravelExtractor.ResolvedReference> selectReference(
            QualifiedTableName table, ConnectorReadDiscovery discovery, String refType, String refName) {
        var snapshot = discovery.referenceSnapshot().apply(refType, refName);
        return snapshot.isEmpty() ? Optional.empty() : Optional.of(
                new TimeTravelExtractor.ResolvedReference(snapshot.getAsLong(), table, Optional.of(discovery)));
    }

    private static String canonicalName(String requested, List<String> names) {
        if (names.contains(requested)) return requested;
        var matches = names.stream().filter(name -> name.equalsIgnoreCase(requested)).toList();
        if (matches.size() > 1) {
            throw new PlannerException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Ambiguous case-insensitive source name: " + requested);
        }
        return matches.isEmpty() ? null : matches.get(0);
    }

    /**
     * Extracts DML operation metadata from a LogicalTableModify RelNode and
     * attaches it to the dispatch context.
     */
    static DispatchQueryContext enrichWithDmlWriteContext(PlannedQuery plan,
                                                          DispatchQueryContext ctx) {
        return plan.dmlWriteTarget()
                .map(target -> {
                    var parts = target.qualifiedTableName();
                    if (parts.size() != 3) {
                        throw new IllegalArgumentException("Distributed write target requires three name components");
                    }
                    var tableName = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                            parts.get(0), parts.get(1), parts.get(2));
                    return ctx.withDmlWriteContext(new DmlWriteContext(
                            tableName, target.operation().name(), List.of(), Optional.empty(),
                            target.deleteMutationMode(), target.mergeMutationMode()));
                })
                .orElse(ctx);
    }

    private org.pangrova.planner.analysis.MetadataTableQuery resolveMetadataListing(java.util.List<String> parts,
            org.pangrova.connector.api.enums.MetadataTableKind kind, QuerySession context) {
        if (catalogRegistry == null) {
            throw new IllegalStateException("SHOW metadata requires the query catalog registry");
        }
        var table = SessionTableNames.resolveTableRef(parts, context);
        var session = SessionContextConverter.toConnectorSession(
                context, table.catalog(), table.schema());
        var metadata = catalogRegistry.getCatalog(table.catalog()).getMetadata(session);
        var listing = metadata.getMetadataListing(session, kind).orElseThrow(() ->
                new org.pangrova.common.exception.PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                        "Catalog '" + table.catalog() + "' has no Native metadata listing for " + kind));
        return new org.pangrova.planner.analysis.MetadataTableQuery(
                List.of(table.catalog(), table.schema(), table.table()), listing);
    }

    RetainedQueryRecoveryPlanner.Compilation recompileRetainedQuery(
            String originalSql, QuerySession fresh, QuerySession.SnapshotReadFence original) {
        var context = QueryExecutionContext.initial(new QueryStateMachine(), originalSql, fresh,
                securityPolicyApplier.getCompiler());
        var compiled = compilation.recompileRetainedRead(context, original);
        return new RetainedQueryRecoveryPlanner.Compilation(compiled.session(), compiled.compiler(),
                compiled.compiledPlan(), compiled.preOptColumnNames(), compiled.observedPolicies());
    }

    private List<QueryExecutionPhase> buildPipeline() {
        var phases = new ArrayList<QueryExecutionPhase>();
        phases.add(new StatementDispatchPhase(statementDispatcher, this::resolveMetadataListing,
                this::extractTimeTravelFromSql));
        phases.add(compilation);
        phases.add(new DistributedDispatchPhase(this::executeDistributedDispatch));
        return List.copyOf(phases);
    }
}
