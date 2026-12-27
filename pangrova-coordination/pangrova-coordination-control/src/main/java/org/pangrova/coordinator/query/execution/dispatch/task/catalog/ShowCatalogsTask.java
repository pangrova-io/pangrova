package org.pangrova.coordinator.query.execution.dispatch.task.catalog;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogProjection;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.parser.api.ast.statement.ShowCatalogsStatement;
import org.pangrova.types.value.TypedRow;

/**
 * Executes SHOW CATALOGS by delegating to {@link ShowDescribeExecutor#executeShowCatalogs}.
 */
public final class ShowCatalogsTask implements MetadataTask<ShowCatalogsStatement> {

    private final Function<QuerySession, List<TypedRow>> list;

    public ShowCatalogsTask(ShowDescribeExecutor executor) {
        this.list = executor::executeShowCatalogs;
    }

    /** Bind the ACL authority and acknowledged projection together. */
    public ShowCatalogsTask(CatalogMetadataAuthority authority, CatalogProjection projection) {
        Objects.requireNonNull(authority, "catalog authority");
        Objects.requireNonNull(projection, "catalog projection");
        this.list = context -> ShowDescribeExecutor.executeShowCatalogs(context, authority, projection);
    }

    @Override
    public StatementResult execute(ShowCatalogsStatement statement, StatementExecutionContext context) {
        List<TypedRow> rows = list.apply(context.session());
        return new StatementResult(rows, List.of("catalog_name"), null, StatementCategory.SHOW);
    }
}
