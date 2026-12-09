package org.pangrova.coordinator.query.execution.dispatch.task;

import java.util.List;
import java.util.Map;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.parser.api.ast.statement.DescribeTableStatement;
import org.pangrova.types.value.TypedRow;
import org.pangrova.types.enums.PangrovaType;

/**
 * Executes DESCRIBE TABLE by delegating to {@link ShowDescribeExecutor#executeDescribeTable}.
 */
public final class DescribeTableTask implements MetadataTask<DescribeTableStatement> {

    private final ShowDescribeExecutor executor;

    public DescribeTableTask(ShowDescribeExecutor executor) {
        this.executor = executor;
    }

    @Override
    public StatementResult execute(DescribeTableStatement statement, StatementExecutionContext context) {
        List<TypedRow> rows = executor.executeDescribeTable(statement, context.session());
        if (!statement.extended()) return StatementResult.fromRows(rows, null, StatementCategory.SHOW);
        return new StatementResult(rows, List.of("column_name", "data_type", "file_storage", "write_default"), null,
                StatementCategory.SHOW, Map.of("column_name", PangrovaType.VARCHAR,
                        "data_type", PangrovaType.VARCHAR, "file_storage", PangrovaType.VARCHAR,
                        "write_default", PangrovaType.VARCHAR));
    }
}
