package org.pangrova.coordinator.query.execution.dispatch.task;

import org.pangrova.coordinator.query.execution.dispatch.MaterializationInsertAdmission;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.materialization.MaterializationSourceReadAdmission;
import org.pangrova.query.api.session.QuerySession;
import java.util.function.BiFunction;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.execution.dispatch.NativeDmlCompileFunction;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.DAGCompletionEvaluator;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.StatementTableTargets;
import org.pangrova.coordinator.query.statement.DdlExecutor;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.SetQuery;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.CreateTableAsSelectStatement;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement;
import org.pangrova.planner.analysis.PlannedQuery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Executes CREATE TABLE AS SELECT (CTAS) in three steps.
 * <ol>
 *   <li>Compiling the inner SELECT to derive output schema (column names + types)</li>
 *   <li>Creating the target table via DDL executor</li>
 *   <li>Dispatching an INSERT SELECT through the native DML pipeline (workers write directly)</li>
 * </ol>
 *
 * <p>The coordinator never touches data rows — schema derivation uses only plan metadata,
 * and data insertion is performed entirely by native workers via Substrait plan execution.</p>
 */
public final class CtasTask implements MetadataTask<CreateTableAsSelectStatement> {

    private static final Logger LOG = LoggerFactory.getLogger(CtasTask.class);

    private final DdlExecutor ddlExecutor;
    private final NativeDmlCompileFunction dmlDispatch;
    private final BiFunction<String, QuerySession, PlannedQuery> compileSource;

    public CtasTask(DdlExecutor ddlExecutor, NativeDmlCompileFunction dmlDispatch,
            BiFunction<String, QuerySession, PlannedQuery> compileSource) {
        this.ddlExecutor = ddlExecutor;
        this.dmlDispatch = dmlDispatch;
        this.compileSource = compileSource;
    }

    @Override
    public StatementResult execute(CreateTableAsSelectStatement statement, StatementExecutionContext context) {
        return DAGCompletionEvaluator.awaitResult(start(statement, context), context.queryId(), () -> { });
    }

    @Override
    public CompletionStage<StatementResult> start(
            CreateTableAsSelectStatement statement, StatementExecutionContext context) {
        return start(statement, context, Optional.empty());
    }

    /** Actual internal CTAS with its original protected INSERT admission. */
    public StatementResult executeMaterialization(CreateTableAsSelectStatement statement,
            StatementExecutionContext context, MaterializationInsertAdmission admission) {
        return DAGCompletionEvaluator.awaitResult(start(statement, context, Optional.of(admission)),
                context.queryId(), () -> { });
    }

    private CompletionStage<StatementResult> start(CreateTableAsSelectStatement statement,
            StatementExecutionContext context, Optional<MaterializationInsertAdmission> materialization) {
        // 1. Compile the inner SELECT to derive output schema
        String innerSql = new AstPrinter().print(statement.query());
        PlannedQuery plannedQuery = compileSource.apply(innerSql, context.session());
        MaterializationSourceReadAdmission.verifyEmptySources(context.session(), plannedQuery);

        // 2. Build column definitions from derived schema
        List<CreateTableStatement.ColumnDefinition> columns = deriveColumnDefinitions(plannedQuery);

        // 3. Create the target table
        CreateTableStatement createStmt = new CreateTableStatement(
                statement.tableName(), columns, statement.ifNotExists(),
                List.of(), List.of(), List.of(), false, Optional.empty(), Map.of());
        if (!ddlExecutor.executeCreateTable(createStmt, context.session())) {
            return CompletableFuture.completedFuture(StatementResult.fromRows(List.of(), null, StatementCategory.DDL));
        }
        LOG.info("event=ctas_table_created table={}", String.join(".", statement.tableName().parts()));

        // 4. Route data insertion through native DML pipeline (workers write directly)
        InsertSelectStatement insertStmt = buildInsertSelect(statement);
        var dispatch = materialization.isPresent()
                ? dmlDispatch.applyMaterialization(context.stateMachine(), context.session(), insertStmt,
                        materialization.orElseThrow())
                : dmlDispatch.apply(context.stateMachine(), context.session(), insertStmt);
        return dispatch.thenApply(result -> completeCtas(statement, context, result));
    }

    private static StatementResult completeCtas(CreateTableAsSelectStatement statement,
            StatementExecutionContext context, DispatchResult result) {
        if (result == null) {
            throw new org.pangrova.common.exception.PangrovaException(
                    org.pangrova.common.enums.PangrovaErrorCode.RUNTIME_TASK_FAILED,
                    "CTAS data insertion dispatch failed for table: "
                            + String.join(".", statement.tableName().parts()));
        }

        String mutatedTable = StatementTableTargets.resolve(statement, context.session()).toString();
        LOG.info("event=ctas_complete table={}", mutatedTable);
        return new StatementResult(List.of(), List.of(), mutatedTable, StatementCategory.DDL);
    }

    /** Derives the actual CTAS declaration from the planned output, preserving parameterized storage types. */
    public static List<CreateTableStatement.ColumnDefinition> deriveColumnDefinitions(PlannedQuery plan) {
        List<String> names = plan.queryOutputColumns();
        List<String> types = plan.queryOutputColumnTypeNames();
        if (names.size() != types.size()) {
            throw new IllegalStateException(
                    "Column name/type count mismatch: " + names.size() + " names vs " + types.size() + " types");
        }
        return java.util.stream.IntStream.range(0, names.size())
                .mapToObj(i -> new CreateTableStatement.ColumnDefinition(
                        names.get(i), org.pangrova.parser.build.type.RawSqlTypeParser.parse(types.get(i)), true,
                        Optional.empty(), Optional.empty()))
                .toList();
    }

    private static InsertSelectStatement buildInsertSelect(CreateTableAsSelectStatement ctas) {
        Statement query = ctas.query();
        SetQuery setQuery;
        if (query instanceof SetQuery sq) {
            setQuery = sq;
        } else if (query instanceof Query q) {
            // Simple SELECT without set operations — wrap in a single-query SetQuery
            setQuery = new SetQuery(List.of(q), List.of());
        } else {
            throw new org.pangrova.common.exception.PangrovaException(
                    org.pangrova.common.enums.PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "CTAS inner query must be a SELECT statement, got: "
                            + query.getClass().getSimpleName());
        }
        return new InsertSelectStatement(
                ctas.tableName(), Optional.empty(), false, setQuery);
    }
}
