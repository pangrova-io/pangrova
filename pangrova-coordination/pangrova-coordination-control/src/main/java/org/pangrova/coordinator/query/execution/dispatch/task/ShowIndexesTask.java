package org.pangrova.coordinator.query.execution.dispatch.task;

import java.util.List;
import java.util.Map;

import org.pangrova.coordinator.indexing.ddl.IndexDdlExecutor;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.parser.api.ast.statement.ShowIndexesStatement;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.TypedRow;

/**
 * Executes SHOW INDEXES by delegating to {@link IndexDdlExecutor#executeShowIndexes}.
 */
public final class ShowIndexesTask implements MetadataTask<ShowIndexesStatement> {

    private final IndexDdlExecutor executor;

    public ShowIndexesTask(IndexDdlExecutor executor) {
        this.executor = executor;
    }

    @Override
    public StatementResult execute(ShowIndexesStatement statement, StatementExecutionContext context) {
        return result(statement, executor.executeShowIndexes(statement, context.session()));
    }

    /** Preserve positional and typed SHOW INDEXES columns for the selected status mode. */
    public static StatementResult result(ShowIndexesStatement statement, List<TypedRow> rows) {
        if (statement.withStatus()) {
            return new StatementResult(rows, IndexDdlExecutor.SHOW_INDEX_STATUS_COLUMNS, null, StatementCategory.INDEX,
                    Map.ofEntries(Map.entry("generation", PangrovaType.INTEGER),
                            Map.entry("current_snapshot_id", PangrovaType.VARCHAR),
                            Map.entry("publication_generation", PangrovaType.INTEGER),
                            Map.entry("publication_snapshot_id", PangrovaType.VARCHAR),
                            Map.entry("published_at", PangrovaType.VARCHAR),
                            Map.entry("freshness_status", PangrovaType.VARCHAR),
                            Map.entry("coverage_status", PangrovaType.VARCHAR),
                            Map.entry("published_source_objects", PangrovaType.BIGINT),
                            Map.entry("current_files", PangrovaType.BIGINT),
                            Map.entry("covered_files", PangrovaType.BIGINT),
                            Map.entry("coverage_ratio", PangrovaType.DOUBLE)));
        }
        return new StatementResult(rows, IndexDdlExecutor.SHOW_INDEX_COLUMNS, null, StatementCategory.INDEX,
                Map.of("generation", PangrovaType.INTEGER));
    }
}
