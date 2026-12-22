package org.pangrova.coordinator.query.execution.dispatch.task;

import java.util.List;
import java.util.Optional;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.StatementTableTargets;
import org.pangrova.coordinator.query.statement.DdlExecutor;
import org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime;
import org.pangrova.parser.api.ast.statement.AlterTableStatement;
import org.pangrova.types.value.TypedRow;

/**
 * Executes ALTER TABLE by delegating to {@link DdlExecutor#executeAlterTable}.
 */
public final class AlterTableTask implements MetadataTask<AlterTableStatement> {

    private final DdlExecutor executor;

    private final Optional<OriginalSdkWriteRuntime> originalSdkWrites;

    public AlterTableTask(DdlExecutor executor) {
        this(executor, Optional.empty());
    }

    public AlterTableTask(DdlExecutor executor, Optional<OriginalSdkWriteRuntime> originalSdkWrites) {
        this.executor = executor;
        this.originalSdkWrites = java.util.Objects.requireNonNull(originalSdkWrites);
    }

    @Override
    public StatementResult execute(AlterTableStatement statement, StatementExecutionContext context) {
        List<TypedRow> rows = executor.executeAlterTable(
                statement, context, originalSdkWrites);
        String mutatedTable = StatementTableTargets.resolve(statement, context.session()).toString();
        return StatementResult.fromRows(rows, mutatedTable, StatementCategory.DDL);
    }
}
