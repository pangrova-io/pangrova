package org.pangrova.coordinator.query.execution.dispatch.task;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.statement.DdlExecutor;
import org.pangrova.parser.api.ast.statement.ExternalTableStatement;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.StatementTableTargets;
import org.pangrova.types.value.TypedRow;

import java.util.List;
import java.util.Objects;
import java.util.function.BiFunction;

/** Uses the ordinary leader-routed DDL task and metadata registration service. */
public final class ExternalTableTask implements MetadataTask<ExternalTableStatement> {
    private final BiFunction<ExternalTableStatement, QuerySession, List<TypedRow>> executeExternal;

    public ExternalTableTask(DdlExecutor executor) {
        this.executeExternal = Objects.requireNonNull(executor)::executeExternalTable;
    }

    @Override public StatementResult execute(ExternalTableStatement statement, StatementExecutionContext context) {
        var rows = executeExternal.apply(statement, context.session());
        return StatementResult.fromRows(rows, StatementTableTargets.resolve(statement, context.session()).toString(),
                StatementCategory.DDL);
    }
}
