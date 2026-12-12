package org.pangrova.coordinator.query.execution.dispatch.task;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.coordinator.query.execution.dispatch.NativeDmlCompileFunction;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.DAGCompletionEvaluator;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.SelectItem;
import org.pangrova.parser.api.ast.SetQuery;
import org.pangrova.parser.api.ast.expression.CastExpression;
import org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.statement.StatementTableTargets;
import org.pangrova.coordinator.query.statement.DdlExecutor;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;

/**
 * Executes CREATE TABLE by delegating to {@link DdlExecutor#executeCreateTable}.
 */
public final class CreateTableTask implements MetadataTask<CreateTableStatement> {

    private final DdlExecutor executor;
    private final java.util.Optional<org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime> original;
    private final NativeDmlCompileFunction nativeWrites;

    public CreateTableTask(DdlExecutor executor) {
        this(executor, java.util.Optional.empty());
    }

    public CreateTableTask(DdlExecutor executor,
            java.util.Optional<org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime> original) {
        this(executor, original, null);
    }

    /** Borrows the same actual Native DML dispatch used by ordinary CREATE TABLE AS SELECT. */
    public CreateTableTask(DdlExecutor executor,
            java.util.Optional<org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime> original,
            NativeDmlCompileFunction nativeWrites) {
        this.executor = executor;
        this.original = java.util.Objects.requireNonNull(original);
        this.nativeWrites = nativeWrites;
    }

    @Override
    public StatementResult execute(CreateTableStatement statement, StatementExecutionContext context) {
        return DAGCompletionEvaluator.awaitResult(start(statement, context), context.queryId(), () -> { });
    }

    @Override
    public CompletionStage<StatementResult> start(CreateTableStatement statement, StatementExecutionContext context) {
        boolean events = CdcTargetKind.fromProperties(statement.properties()) == CdcTargetKind.EVENT_TABLE;
        if (events && nativeWrites == null) {
            throw new UnsupportedOperationException("Realtime event CREATE requires its original Native task host");
        }
        if (!executor.executeCreateTable(statement, context, original)) {
            return CompletableFuture.completedFuture(StatementResult.fromRows(List.of(), null, StatementCategory.DDL));
        }
        String mutatedTable = StatementTableTargets.resolve(statement, context.session()).toString();
        var complete = StatementResult.fromRows(List.of(), mutatedTable, StatementCategory.DDL);
        if (!events) return CompletableFuture.completedFuture(complete);
        long version = executor.realtimeEventBaseVersion(statement, context.session());
        if (version == 0) {
            return initializeAfterEmptyWrite(context.stateMachine(),
                    () -> nativeWrites.apply(context.stateMachine(), context.session(), emptyEventInsert(statement)),
                    () -> executor.initializeRealtimeEventTable(statement, context.session()), complete);
        }
        executor.initializeRealtimeEventTable(statement, context.session());
        return CompletableFuture.completedFuture(complete);
    }

    /** The Native v1 signal releases the write future, not the parent CREATE result. */
    static CompletionStage<StatementResult> initializeAfterEmptyWrite(QueryStateMachine parent,
            Supplier<CompletionStage<DispatchResult>> emptyWrite, Runnable initialize, StatementResult complete) {
        parent.deferTerminalUntilControlPlaneResult();
        return emptyWrite.get().thenApply(result -> {
            if (result == null) {
                throw new IllegalStateException("Realtime event CREATE has no original Native result");
            }
            initialize.run();
            return complete;
        });
    }

    /** The original empty typed INSERT remains a real Native write plan, never a fabricated empty receipt. */
    static InsertSelectStatement emptyEventInsert(CreateTableStatement statement) {
        List<SelectItem> columns = statement.columns().stream().map(column -> (SelectItem) new ExpressionItem(
                new CastExpression(Literal.ofNull(), column.type()), Optional.of(column.name()))).toList();
        var empty = new Query(false, columns, List.of(), List.of(), Optional.of(Literal.ofBoolean(false)),
                List.of(), Optional.empty(), Optional.empty(), List.of(), List.of(), Optional.empty(), Optional.empty(),
                Optional.empty());
        return new InsertSelectStatement(statement.tableName(), Optional.empty(), false, new SetQuery(List.of(empty)));
    }
}
