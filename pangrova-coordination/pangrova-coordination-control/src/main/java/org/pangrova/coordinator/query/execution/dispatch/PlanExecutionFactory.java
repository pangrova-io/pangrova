package org.pangrova.coordinator.query.execution.dispatch;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.CreateContinuousQueryStatement;
import org.pangrova.parser.api.ast.CreateDynamicTableStatement;
import org.pangrova.parser.api.ast.CreateMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.AlterDynamicTableAction;
import org.pangrova.parser.api.ast.statement.AlterDynamicTableStatement;
import org.pangrova.parser.api.ast.statement.AlterMaterializedViewAction;
import org.pangrova.parser.api.ast.statement.AlterMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.RefreshMaterializedViewStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.protocol.catalog.MaterializationTaskContract;
import org.pangrova.query.session.SessionTableNames;

import org.pangrova.query.api.enums.StatementCategory;

import org.pangrova.query.statement.StatementTableTargets;

import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.DAGCompletionEvaluator;
import org.pangrova.execution.task.DispatchResult;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.pangrova.query.api.session.QuerySession;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.coordinator.query.statement.dml.FileColumnMimeValidator;
import org.pangrova.coordinator.query.statement.dml.GeneratedColumnWriteGuard;
import org.pangrova.coordinator.query.statement.dml.ManagedFileWriteGuard;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.parser.api.ast.InsertStatement;
import org.pangrova.parser.api.ast.statement.ExplainStatement;
import org.pangrova.parser.api.ast.statement.dml.DeleteStatement;
import org.pangrova.parser.api.ast.statement.dml.InsertOverwriteStatement;
import org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement;
import org.pangrova.parser.api.ast.statement.dml.MergeStatement;
import org.pangrova.parser.api.ast.statement.dml.UpdateStatement;
import org.pangrova.types.value.TypedRow;

import static org.pangrova.common.validation.Preconditions.checkNotNull;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementExecutionFactory;

/**
 * Executes statements that require compilation to a Substrait plan and
 * dispatch to native workers: INSERT, DELETE, UPDATE, MERGE, and EXPLAIN.
 *
 * <p>All relational DML, including VALUES relations, is routed through the native DML
 * dispatch pipeline via {@link NativeDmlCompileFunction}. EXPLAIN compiles
 * the inner statement and returns the plan text.</p>
 */
public final class PlanExecutionFactory implements StatementExecutionFactory<Statement> {

    private static final org.slf4j.Logger LOG =
            org.slf4j.LoggerFactory.getLogger(PlanExecutionFactory.class);

    private final ManagedInsertAuthority managed;
    private final BiFunction<RefreshTarget, StatementExecutionContext, InsertSelectStatement>
            prepareRefresh;
    private final NativeDmlCompileFunction dmlDispatch;
    private final Consumer<String> writeCompleteCallback;
    private final BiFunction<String, QuerySession, String> explainCompiler;
    private final org.pangrova.metadata.catalog.registry.CatalogRegistry catalogRegistry;
    private final org.pangrova.coordinator.generation.port.GeneratedValueOperations
            generatedValueMaterialization;

    private final org.pangrova.coordinator.file.importing.StageImportWriteAdmission stageWrites;

    /**
     * Creates a plan execution factory from its bundled dependencies.
     *
     * @param ctx bundled dependencies for plan execution
     */
    public PlanExecutionFactory(PlanExecutionFactoryContext ctx) {
        this.managed = null;
        this.prepareRefresh = null;
        this.dmlDispatch = checkNotNull(ctx.dmlDispatch(), "dmlDispatch");
        this.writeCompleteCallback = ctx.writeCompleteCallback();
        this.explainCompiler = checkNotNull(ctx.explainCompiler(), "explainCompiler");
        this.catalogRegistry = ctx.catalogRegistry();
        this.generatedValueMaterialization = ctx.generatedValueMaterialization();
        this.stageWrites = ctx.stageWrites();
    }

    /** A dedicated Meta host has exactly one write shape. Other statements remain unregistered. */
    public static PlanExecutionFactory managedInsert(
            NativeDmlCompileFunction compile, ManagedInsertAuthority authority) {
        return new PlanExecutionFactory(compile, authority, null, null);
    }

    /** Bind preparation once at host construction. Callers cannot supply an alternate plan or proof. */
    public static PlanExecutionFactory managedInsert(NativeDmlCompileFunction compile, ManagedInsertAuthority authority,
            BiFunction<RefreshTarget, StatementExecutionContext, InsertSelectStatement> prepare) {
        return new PlanExecutionFactory(compile, authority, checkNotNull(prepare, "refresh preparation"), null);
    }

    /** Install the optional Stage authority once when constructing the managed query host. */
    public PlanExecutionFactory withStageAdmission(
            org.pangrova.coordinator.file.importing.StageImportWriteAdmission admission) {
        if (managed == null || stageWrites != null) throw new IllegalStateException("Expected a managed query host");
        return new PlanExecutionFactory(dmlDispatch, managed, prepareRefresh, checkNotNull(admission, "Stage writes"));
    }

    private PlanExecutionFactory(NativeDmlCompileFunction compile, ManagedInsertAuthority authority,
            BiFunction<RefreshTarget, StatementExecutionContext, InsertSelectStatement> prepare,
            org.pangrova.coordinator.file.importing.StageImportWriteAdmission admission) {
        this.prepareRefresh = prepare;
        this.managed = checkNotNull(authority, "managed INSERT authority");
        this.dmlDispatch = checkNotNull(compile, "dmlDispatch");
        this.writeCompleteCallback = null;
        this.explainCompiler = null;
        this.catalogRegistry = null;
        this.generatedValueMaterialization = null;
        this.stageWrites = admission;
    }

    @Override
    public Set<Class<? extends Statement>> supportedTypes() {
        if (managed != null) return Set.of(InsertStatement.class, DeleteStatement.class, MergeStatement.class);
        return Set.of(DeleteStatement.class, UpdateStatement.class,
                MergeStatement.class, InsertStatement.class,
                InsertOverwriteStatement.class, InsertSelectStatement.class,
                ExplainStatement.class);
    }

    @Override
    public boolean usesCoordinatorStatementAuthority(Statement statement) {
        // EXPLAIN produces a local Flight result. Native DML is fenced by task issuance and the write journal.
        return statement instanceof ExplainStatement;
    }

    @Override
    public StatementResult execute(Statement statement, StatementExecutionContext ctx) {
        return DAGCompletionEvaluator.awaitResult(start(statement, ctx), ctx.queryId(), () -> { });
    }

    @Override
    public CompletionStage<StatementResult> start(Statement statement, StatementExecutionContext ctx) {
        if (managed != null && !(statement instanceof InsertStatement)) {
            if (!(statement instanceof DeleteStatement || statement instanceof MergeStatement)
                    || ctx.session() == null || ctx.stateMachine() == null
                    || !ctx.queryId().equals(ctx.session().queryId())
                    || ctx.stateMachine().getSql() == null
                    || !statement.equals(new AntlrSqlParser().parse(ctx.stateMachine().getSql()))) {
                throw new SecurityException("Missing original managed mutation statement");
            }
            var target = StatementTableTargets.resolve(statement, ctx.session());
            if (target == null) throw new SecurityException("Missing managed mutation target");
            managed.requirePaimonMutationPreflight(ctx.session(), ctx.stateMachine(), target);
        }
        if (statement instanceof ExplainStatement s) {
            return CompletableFuture.completedFuture(executeExplain(s, ctx));
        }
        if (statement instanceof InsertStatement
                || statement instanceof InsertOverwriteStatement
                || statement instanceof InsertSelectStatement) {
            return executeDml(statement, ctx);
        }
        if (statement instanceof DeleteStatement delStmt) {
            return executeDml(delStmt, ctx);
        }
        if (statement instanceof UpdateStatement updStmt) {
            return executeDml(updStmt, ctx);
        }
        if (statement instanceof MergeStatement mergeStmt) {
            return executeDml(mergeStmt, ctx);
        }
        throw new UnsupportedOperationException(
                "Unsupported plan statement: " + statement.getClass().getSimpleName());
    }

    /** Logical kind and name come from the exact admitted foreground statement. */
    public record RefreshTarget(Identifier name, boolean dynamic) {
        static RefreshTarget from(Statement statement) {
            if (statement instanceof RefreshMaterializedViewStatement view) {
                return new RefreshTarget(view.name(), false);
            }
            if (statement instanceof AlterMaterializedViewStatement view
                    && view.action() instanceof AlterMaterializedViewAction.Refresh) {
                return new RefreshTarget(view.name(), false);
            }
            if (statement instanceof AlterDynamicTableStatement alter
                    && alter.action() instanceof AlterDynamicTableAction.Refresh) {
                return new RefreshTarget(alter.name(), true);
            }
            throw deniedRefresh();
        }
    }

    /** Only the original foreground REFRESH handler may request the frozen private write. */
    public StatementResult executeRefresh(Statement statement, StatementExecutionContext ctx) {
        return DAGCompletionEvaluator.awaitResult(startRefresh(statement, ctx), ctx.queryId(), () -> { });
    }

    /** Keep the original metadata task open through the dispatch without blocking its execution thread. */
    public CompletionStage<StatementResult> startRefresh(
            Statement statement, StatementExecutionContext ctx) {
        if (prepareRefresh == null || ctx.session() == null || ctx.stateMachine() == null) throw deniedRefresh();
        var session = ctx.session();
        var authority = session.originalStatementAuthority().orElseThrow(PlanExecutionFactory::deniedRefresh);
        var state = ctx.stateMachine();
        var owner = state.journalGrant();
        var foreground = session.sqlSessionAdmission();
        var original = foreground.map(admission ->
                admission.acceptedQuery().orElseThrow(PlanExecutionFactory::deniedRefresh));
        if (!ctx.queryId().equals(authority.queryId()) || !ctx.queryId().equals(session.queryId())
                || owner == null || !owner.executionId().equals(ctx.queryId()) || state.isTerminal()
                || !state.hasJournalOwnership() || !state.hasJournalPublisher()
                || !session.tenantId().equals(authority.tenantId())
                || session.userIdentity() == null || !session.userIdentity().principal().equals(authority.principal())
                || foreground.isPresent() && !foreground.orElseThrow().foregroundProof()
                        .orElseThrow(PlanExecutionFactory::deniedRefresh).identity().equals(session.userIdentity())
                || foreground.isEmpty() && state.scheduledMaterializationRefresh().orElse(null) != authority
                || session.stageImportWrite().isPresent() || session.internalMaterializationExecution()
                || state.getSql() == null || !statement.equals(new AntlrSqlParser().parse(state.getSql()))) {
            throw deniedRefresh();
        }
        var target = RefreshTarget.from(statement);
        var logical = SessionTableNames.resolveTableRef(target.name().parts(), session);
        var insert = prepareRefresh.apply(target, ctx);
        if (foreground.isPresent() && foreground.orElseThrow().acceptedQuery()
                        .orElseThrow(PlanExecutionFactory::deniedRefresh) != original.orElseThrow()
                || foreground.isEmpty() && state.scheduledMaterializationRefresh().orElse(null) != authority
                || !owner.equals(state.journalGrant()) || state.isTerminal()) {
            throw deniedRefresh();
        }
        requireRefreshTarget(ctx.queryId(), logical.catalog(), insert);
        // executeDml borrows the exact confirmed seed from the original admitted statement via managed.metadata.
        return executeDml(insert, ctx).thenApply(ignored -> new StatementResult(List.of(), List.of(),
                logical.toString(), StatementCategory.DYNAMIC_TABLE));
    }

    /** Confirmed declaration plus its optional native bootstrap. IF NOT EXISTS
     * explicitly returns no write; success for new CREATE waits for actual DML. */
    public record CreateBootstrap(StatementResult result, Optional<InsertSelectStatement> insert) {
        public CreateBootstrap {
            java.util.Objects.requireNonNull(result);
            java.util.Objects.requireNonNull(insert);
        }
    }

    public StatementResult executeCreateMaterialization(Statement statement, StatementExecutionContext ctx,
            Supplier<CreateBootstrap> prepare) {
        return DAGCompletionEvaluator.awaitResult(startCreateMaterialization(statement, ctx, prepare),
                ctx.queryId(), () -> { });
    }

    public CompletionStage<StatementResult> startCreateMaterialization(Statement statement,
            StatementExecutionContext ctx, Supplier<CreateBootstrap> prepare) {
        return startDefinitionMaterialization(statement,ctx,prepare,false);
    }

    /** SET REFRESH_MODE must wait for a real FULL publication by its original accepted statement. */
    public StatementResult executeMaterializationModeChange(Statement statement,StatementExecutionContext ctx,Supplier<CreateBootstrap> prepare){
        return DAGCompletionEvaluator.awaitResult(startMaterializationModeChange(statement,ctx,prepare),ctx.queryId(),()->{});
    }
    public CompletionStage<StatementResult> startMaterializationModeChange(Statement statement,StatementExecutionContext ctx,
            Supplier<CreateBootstrap> prepare){
        return startDefinitionMaterialization(statement,ctx,prepare,true);
    }
    private CompletionStage<StatementResult> startDefinitionMaterialization(Statement statement,
            StatementExecutionContext ctx,Supplier<CreateBootstrap> prepare,boolean modeChange){
        if (prepareRefresh == null || ctx.session() == null || ctx.stateMachine() == null) throw deniedRefresh();
        var session = ctx.session();
        var admission = session.sqlSessionAdmission().orElseThrow(PlanExecutionFactory::deniedRefresh);
        var original = admission.acceptedQuery().orElseThrow(PlanExecutionFactory::deniedRefresh);
        var state = ctx.stateMachine();
        var owner = state.journalGrant();
        Identifier name;
        if(modeChange){
            if(statement instanceof AlterDynamicTableStatement dynamic&&dynamic.action() instanceof AlterDynamicTableAction.SetRefreshMode)name=dynamic.name();
            else if(statement instanceof AlterMaterializedViewStatement view&&view.action() instanceof AlterMaterializedViewAction.SetRefreshMode)name=view.name();
            else throw deniedRefresh();
        }else{
            if (statement instanceof CreateDynamicTableStatement dynamic) name = dynamic.name();
            else if (statement instanceof CreateContinuousQueryStatement continuous) name = continuous.asDynamicTable().name();
            else if (statement instanceof CreateMaterializedViewStatement view) name = view.name();
            else throw deniedRefresh();
        }
        if (!ctx.queryId().equals(session.queryId()) || !ctx.queryId().equals(admission.queryId())
                || owner == null || !owner.executionId().equals(ctx.queryId()) || state.isTerminal()
                || !state.hasJournalOwnership() || !state.hasJournalPublisher()
                || !session.tenantId().equals(admission.tenantId()) || session.userIdentity() == null
                || !session.userIdentity().principal().equals(admission.principal())
                || !admission.foregroundProof().orElseThrow(PlanExecutionFactory::deniedRefresh)
                        .identity().equals(session.userIdentity())
                || session.maintenanceStatementAuthority().isPresent() || session.stageImportWrite().isPresent()
                || session.internalMaterializationExecution() || state.getSql() == null
                || !statement.equals(new AntlrSqlParser().parse(state.getSql()))) throw deniedRefresh();
        var logical = SessionTableNames.resolveTableRef(name.parts(), session);
        var prepared = prepare.get();
        if (admission.acceptedQuery().orElseThrow(PlanExecutionFactory::deniedRefresh) != original
                || !owner.equals(state.journalGrant()) || state.isTerminal()) throw deniedRefresh();
        if(prepared.insert().isEmpty()&&modeChange)throw deniedRefresh();
        if (prepared.insert().isEmpty()) return CompletableFuture.completedFuture(prepared.result());
        var insert = prepared.insert().orElseThrow();
        requireRefreshTarget(ctx.queryId(), logical.catalog(), insert);
        return executeDml(insert, ctx).thenApply(ignored -> prepared.result());
    }

    static void requireRefreshTarget(String execution, String catalog, InsertSelectStatement insert) {
        if (insert == null || insert.overwrite() || insert.columns().isPresent()
                || !insert.tableName().parts().equals(List.of(catalog, InternalNamespace.SCHEMA_NAME,
                        MaterializationTaskContract.candidate(execution)))) {
            throw deniedRefresh();
        }
    }

    private static SecurityException deniedRefresh() {
        return new SecurityException("Missing or changed original REFRESH admission");
    }

    private CompletionStage<StatementResult> executeDml(Statement statement, StatementExecutionContext ctx) {
        validateDmlAdmission(statement, ctx.session(), ctx.session().stageImportWrite().isPresent()
                ? checkNotNull(ctx.stateMachine(), "Stage DML query state").getSql() : null);
        // The Native write can finish before the dispatcher publishes its bounded
        // control-plane acknowledgement. Keep FINISHED hidden until that endpoint exists.
        checkNotNull(ctx.stateMachine(), "DML query state")
                .deferTerminalUntilControlPlaneResult();
        return dmlDispatch.apply(ctx.stateMachine(), ctx.session(), statement)
                .thenApply(result -> completeDml(statement, ctx, result));
    }

    private StatementResult completeDml(Statement statement, StatementExecutionContext ctx, DispatchResult result) {
        if (result == null) {
            throw new PangrovaException(
                    PangrovaErrorCode.RUNTIME_TASK_FAILED,
                    "Native DML dispatch returned null for "
                            + statement.getClass().getSimpleName());
        }
        var mutatedRef = StatementTableTargets.resolve(statement, ctx.session());
        String mutatedTable = mutatedRef == null ? null : mutatedRef.toString();
        if (writeCompleteCallback != null && mutatedTable != null) {
            try {
                writeCompleteCallback.accept(mutatedTable);
            } catch (RuntimeException callbackFailure) {
                // The fenced catalog commit has already completed. A best-effort
                // maintenance notification must not turn that durable success into
                // a client-visible write failure and trigger an unsafe retry.
                LOG.warn("event=write_complete_callback_failed table={} queryId={} error={}",
                        mutatedTable, ctx.session().queryId(), callbackFailure.getMessage());
            }
        }
        return new StatementResult(List.of(), List.of(),
                mutatedTable, StatementCategory.DML);
    }

    private void validateDmlAdmission(Statement statement, QuerySession querySession, String originalSql) {
        requireStageAuthority(statement, querySession);
        // MERGE borrows the pin acquired during protected compilation. Opening the ordinary
        // INSERT metadata lease here would require INSERT even for an UPDATE-only MERGE.
        if (statement instanceof DeleteStatement || managed != null && statement instanceof MergeStatement) return;
        List<List<Expression>> rows = null;
        Optional<List<String>> explicitColumns = Optional.empty();
        if (statement instanceof InsertStatement insert) {
            rows = insert.values();
            explicitColumns = insert.columns();
        } else if (statement instanceof InsertOverwriteStatement overwrite) {
            rows = overwrite.values();
            explicitColumns = overwrite.columns();
        }
        if (rows != null) {
            if (rows.isEmpty()) {
                throw new PangrovaException(
                        PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                        "INSERT VALUES requires at least one row");
            }
            if (managed == null) checkNotNull(catalogRegistry, "INSERT VALUES requires catalog metadata");
        }
        if (catalogRegistry == null && managed == null) return;
        var ref = StatementTableTargets.resolve(statement, querySession);
        if (ref == null) {
            if (managed != null) throw new SecurityException("Missing managed INSERT target");
            return;
        }
        var connectorSession = SessionContextConverter.toConnectorSession(querySession, ref.catalog(), ref.schema());
        var metadata = managed == null ? catalogRegistry.getCatalog(ref.catalog()).getMetadata(connectorSession)
                : managed.metadata(querySession, connectorSession, ref);
        // The write allocation independently revalidates its authority before opening the output handle.
        var table = metadata.describeNamedTable(connectorSession, new SchemaTableName(ref.schema(), ref.table()))
                .orElseThrow(() -> new PangrovaException(
                        PangrovaErrorCode.METADATA_TABLE_NOT_FOUND, "Table not found: " + ref));
        if (rows != null) {
            List<String> columns = explicitColumns.orElse(table.columns());
            FileColumnMimeValidator.validate(table, columns, rows);
            if (querySession.stageImportWrite().isPresent()) {
                stageWrites.require(querySession, originalSql, (InsertStatement) statement, table);
            } else {
                ManagedFileWriteGuard.requireSupported(table, columns, rows);
            }
        } else {
            ManagedFileWriteGuard.requireComputedWritesSupported(table, statement);
        }
        requireGeneratedPlan(statement, querySession, connectorSession, table, ref);
    }

    private void requireStageAuthority(Statement statement, QuerySession querySession) {
        if (querySession.stageImportWrite().isPresent()
                && (!(statement instanceof InsertStatement) || stageWrites == null
                        || catalogRegistry == null && managed == null)) {
            throw new org.pangrova.security.api.exception.AccessDeniedException("Stage requires exact kernel INSERT");
        }
    }

    private void requireGeneratedPlan(Statement statement, QuerySession querySession, ConnectorSession connectorSession,
            ConnectorTableMetadata table, QualifiedTableName ref) {
        if (managed != null) {
            GeneratedColumnWriteGuard.requirePlan(table, connectorSession, statement.getClass().getSimpleName(),
                    querySession.userIdentity(), (definitions, principal) -> {
                        if (!(statement instanceof InsertStatement) || querySession.stageImportWrite().isPresent()
                                || querySession.internalMaterializationExecution()) {
                            throw new SecurityException("Expected a managed VALUES INSERT for generated columns");
                        }
                        managed.requireGeneratedPreflight(querySession, connectorSession, ref,
                                definitions, principal);
                    });
            return;
        }
        GeneratedColumnWriteGuard.requireNativeMaterializationPlan(
                table, connectorSession, ref, statement.getClass().getSimpleName(),
                generatedValueMaterialization, querySession.userIdentity(),
                (statement instanceof InsertStatement || statement instanceof InsertSelectStatement)
                        && querySession.stageImportWrite().isEmpty()
                        && !querySession.internalMaterializationExecution());
    }

    private StatementResult executeExplain(ExplainStatement stmt,
                                            StatementExecutionContext ctx) {
        String innerSql = new AstPrinter().print(stmt.innerStatement());
        String planText = explainCompiler.apply(innerSql, ctx.session());
        List<TypedRow> rows = List.of(
                TypedRow.builder().putString("plan", planText).build());
        return new StatementResult(rows, List.of("plan"),
                null, StatementCategory.EXPLAIN);
    }
}
