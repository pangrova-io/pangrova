package org.pangrova.coordinator.query.execution.dispatch.task.catalog;

import java.util.List;
import java.util.Objects;
import java.util.function.BiFunction;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.parser.api.ast.ShowSchemasStatement;
import org.pangrova.types.value.TypedRow;

/**
 * Executes SHOW SCHEMAS with the selected authority and one SQL result shape.
 */
public final class ShowSchemasTask implements MetadataTask<ShowSchemasStatement> {

    private final BiFunction<ShowSchemasStatement, QuerySession, List<TypedRow>> list;

    public ShowSchemasTask(ShowDescribeExecutor executor) {
        this(executor::executeShowSchemas);
    }

    /** Bind a statement-scoped reader when there is no connector metadata graph. */
    public ShowSchemasTask(BiFunction<ShowSchemasStatement, QuerySession, List<TypedRow>> list) {
        this.list = Objects.requireNonNull(list, "schema reader");
    }

    @Override
    public StatementResult execute(ShowSchemasStatement statement, StatementExecutionContext context) {
        List<TypedRow> rows = list.apply(statement, context.session());
        return new StatementResult(rows, List.of("schema_name"), null, StatementCategory.SHOW);
    }
}
