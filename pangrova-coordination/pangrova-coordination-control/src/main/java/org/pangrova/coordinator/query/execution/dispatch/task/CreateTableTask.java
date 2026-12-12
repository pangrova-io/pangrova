package org.pangrova.coordinator.query.execution.dispatch.task;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.coordinator.query.execution.dispatch.NativeDmlCompileFunction;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.DAGCompletionEvaluator;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.statement.StatementTableTargets;
import org.pangrova.coordinator.query.statement.DdlExecutor;
import org.pangrova.coordinator.query.statement.OriginalRealtimeEventCreate;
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
        if (events) {
            if (nativeWrites == null) {
                throw new UnsupportedOperationException("Realtime event CREATE requires its original Native task host");
            }
            var created = executor.executeRealtimeEventCreate(statement, context, original);
            if (created.isEmpty()) return skipped();
            var admitted = created.orElseThrow();
            return initializeAfterEmptyWrite(context.stateMachine(),
                    () -> nativeWrites.applyRealtimeCreate(context.stateMachine(), context.session(), admitted),
                    admitted, completed(statement, context));
        }
        return executor.executeCreateTable(statement, context, original)
                ? CompletableFuture.completedFuture(completed(statement, context)) : skipped();
    }

    private static CompletionStage<StatementResult> skipped() {
        return CompletableFuture.completedFuture(StatementResult.fromRows(List.of(), null, StatementCategory.DDL));
    }

    private static StatementResult completed(CreateTableStatement statement, StatementExecutionContext context) {
        String mutatedTable = StatementTableTargets.resolve(statement, context.session()).toString();
        return StatementResult.fromRows(List.of(), mutatedTable, StatementCategory.DDL);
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
        return OriginalRealtimeEventCreate.emptyEventInsert(statement);
    }
}
