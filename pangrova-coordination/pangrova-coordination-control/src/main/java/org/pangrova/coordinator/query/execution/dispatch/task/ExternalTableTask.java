package org.pangrova.coordinator.query.execution.dispatch.task;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.statement.DdlExecutor;
import org.pangrova.parser.api.ast.statement.ExternalTableStatement;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.StatementTableTargets;

/** Uses the ordinary leader-routed DDL task and metadata registration service. */
public final class ExternalTableTask implements MetadataTask<ExternalTableStatement> {
    private final DdlExecutor executor;

    public ExternalTableTask(DdlExecutor executor) { this.executor = java.util.Objects.requireNonNull(executor); }

    @Override public StatementResult execute(ExternalTableStatement statement, StatementExecutionContext context) {
        var rows = executor.executeExternalTable(statement, context.session());
        return StatementResult.fromRows(rows, StatementTableTargets.resolve(statement, context.session()).toString(),
                StatementCategory.DDL);
    }
}
