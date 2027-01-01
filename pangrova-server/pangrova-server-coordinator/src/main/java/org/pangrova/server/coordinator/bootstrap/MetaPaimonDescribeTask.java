package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.metastore.client.PaimonCatalogClient.SchemaPurpose;
import org.pangrova.parser.api.ast.statement.DescribeTableStatement;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.DescribeRelation;

/** Resolve the exact SDK schema and any accepted head without opening data files. */
record MetaPaimonDescribeTask(MetaPaimonTables tables) implements MetadataTask<DescribeTableStatement> {
    @Override
    public StatementResult execute(DescribeTableStatement statement, StatementExecutionContext context) {
        var relation = DescribeRelation.resolve(statement, context.session());
        if (statement.extended() || relation.relation().metadataKind().isPresent()) {
            throw new IllegalArgumentException("Expected an ordinary Paimon table description");
        }
        var target = relation.base();
        return tables.execute(statement, context, target, selected -> {
            var previous = selected.read(SchemaPurpose.DESCRIBE, selected.access().deadline());
            var metadata = MetaPaimonRead.describeSchema(tables, selected, previous);
            var rows = ShowDescribeExecutor.describeRows(metadata);
            selected.requireCurrent();
            return StatementResult.fromRows(rows, null, StatementCategory.SHOW);
        });
    }
}
