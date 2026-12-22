package org.pangrova.coordinator.query.execution.dispatch.task.stream;

import java.util.List;
import java.util.Optional;
import java.util.function.Function;

import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.coordinator.streaming.enums.EventWorkerCapacity;
import org.pangrova.streaming.api.enums.StreamLifecycleState;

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

    private final Function<String, EventWorkerCapacity> eventCapacity;

    /** The tenant is resolved from the visible stream before sampling Worker capacity. */
    public DescribeStreamTask(StreamDdlExecutor executor, Function<String, EventWorkerCapacity> eventCapacity) {
        this.executor = java.util.Objects.requireNonNull(executor);
        this.eventCapacity = java.util.Objects.requireNonNull(eventCapacity);
    }

    private EventWorkerCapacity capacity(StreamState state) {
        if (state.targetKind() != CdcTargetKind.EVENT_TABLE) return EventWorkerCapacity.NOT_APPLICABLE;
        if (state.lifecycleState() != StreamLifecycleState.RUNNING) return EventWorkerCapacity.INACTIVE;
        return eventCapacity.apply(state.tenantId());
    }

    @Override
    public StatementResult execute(DescribeStreamStatement statement, StatementExecutionContext context) {
        String tenantId = resolveTenantId(context);
        String streamName = statement.name().parts().get(statement.name().parts().size() - 1);
        Optional<StreamState> state = executor.describe(streamName, tenantId);
        List<TypedRow> rows = state.map(stream -> StreamMetadataProjection.description(
                        stream, capacity(stream)))
                .map(List::of)
                .orElse(List.of());
        return new StatementResult(rows, StreamMetadataProjection.DESCRIPTION_COLUMNS, null, StatementCategory.STREAM);
    }

    private static String resolveTenantId(StatementExecutionContext ctx) {
        return ctx.session() != null && ctx.session().tenantId() != null
                ? ctx.session().tenantId() : "";
    }
}
