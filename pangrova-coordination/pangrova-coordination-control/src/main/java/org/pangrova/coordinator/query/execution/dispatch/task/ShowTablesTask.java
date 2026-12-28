package org.pangrova.coordinator.query.execution.dispatch.task;

import java.util.List;
import java.util.Objects;
import java.util.function.BiFunction;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.parser.api.ast.statement.ShowTablesStatement;
import org.pangrova.types.value.TypedRow;

/**
 * Executes SHOW TABLES by delegating to {@link ShowDescribeExecutor#executeShowTables}.
 */
public final class ShowTablesTask implements MetadataTask<ShowTablesStatement> {

    private final BiFunction<ShowTablesStatement, QuerySession, List<TypedRow>> list;

    public ShowTablesTask(ShowDescribeExecutor executor) {
        this(executor::executeShowTables);
    }

    /** Select the statement reader without constructing connector metadata for a name-only lookup. */
    public ShowTablesTask(BiFunction<ShowTablesStatement, QuerySession, List<TypedRow>> list) {
        this.list = Objects.requireNonNull(list, "table reader");
    }

    @Override
    public StatementResult execute(ShowTablesStatement statement, StatementExecutionContext context) {
        List<TypedRow> rows = list.apply(statement, context.session());
        return new StatementResult(rows, List.of("table_name"), null, StatementCategory.SHOW);
    }
}
