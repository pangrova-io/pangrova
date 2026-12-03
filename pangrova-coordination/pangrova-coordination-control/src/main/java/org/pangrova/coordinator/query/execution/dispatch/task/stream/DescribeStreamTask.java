package org.pangrova.coordinator.query.execution.dispatch.task.stream;

import java.util.List;
import java.util.Optional;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.streaming.coordinator.StreamDdlExecutor;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.parser.api.ast.statement.stream.DescribeStreamStatement;
import org.pangrova.types.value.TypedRow;

/**
 * Executes DESCRIBE STREAM by delegating to {@link StreamDdlExecutor#describe}.
 */
public final class DescribeStreamTask implements MetadataTask<DescribeStreamStatement> {

    private final StreamDdlExecutor executor;

    public DescribeStreamTask(StreamDdlExecutor executor) {
        this.executor = executor;
    }

    @Override
    public StatementResult execute(DescribeStreamStatement statement, StatementExecutionContext context) {
        String tenantId = resolveTenantId(context);
        String streamName = statement.name().parts().get(statement.name().parts().size() - 1);
        Optional<StreamState> state = executor.describe(streamName, tenantId);
        List<TypedRow> rows = state.map(StreamMetadataProjection::description)
                .map(List::of)
                .orElse(List.of());
        return new StatementResult(rows, StreamMetadataProjection.DESCRIPTION_COLUMNS, null, StatementCategory.STREAM);
    }

    private static String resolveTenantId(StatementExecutionContext ctx) {
        return ctx.session() != null && ctx.session().tenantId() != null
                ? ctx.session().tenantId() : "";
    }
}
