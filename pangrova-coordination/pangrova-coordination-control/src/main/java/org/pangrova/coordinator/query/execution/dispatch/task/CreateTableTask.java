package org.pangrova.coordinator.query.execution.dispatch.task;

import java.util.List;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.StatementTableTargets;
import org.pangrova.coordinator.query.statement.DdlExecutor;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.types.value.TypedRow;

/**
 * Executes CREATE TABLE by delegating to {@link DdlExecutor#executeCreateTable}.
 */
public final class CreateTableTask implements MetadataTask<CreateTableStatement> {

    private final DdlExecutor executor;
    private final java.util.Optional<org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime> original;

    public CreateTableTask(DdlExecutor executor) {
        this(executor, java.util.Optional.empty());
    }

    public CreateTableTask(DdlExecutor executor,
            java.util.Optional<org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime> original) {
        this.executor = executor;
        this.original = java.util.Objects.requireNonNull(original);
    }

    @Override
    public StatementResult execute(CreateTableStatement statement, StatementExecutionContext context) {
        List<TypedRow> rows = executor.executeCreateTable(statement, context, original);
        String mutatedTable = StatementTableTargets.resolve(statement, context.session()).toString();
        return StatementResult.fromRows(rows, mutatedTable, StatementCategory.DDL);
    }
}
