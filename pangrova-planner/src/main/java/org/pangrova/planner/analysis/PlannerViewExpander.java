package org.pangrova.planner.analysis;

import org.pangrova.planner.api.exception.PlannerException;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;

import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.calcite.sql2rel.StandardConvertletTable;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.planner.sqlnode.PangrovaParserFactory;
import org.pangrova.planner.validation.PangrovaSqlOperatorTable;

/** One conversion's view expansion, retaining its cluster, catalog bindings and parser semantics. */
final class PlannerViewExpander implements RelOptTable.ViewExpander {
    private static final int MAX_DEPTH = 64;
    private final PangrovaParserFactory parser;
    private final CalciteCatalogReader catalog;
    private final RelOptCluster cluster;
    private final PangrovaSqlOperatorTable operators;
    private final Deque<ViewIdentity> active = new ArrayDeque<>();

    PlannerViewExpander(PangrovaParserFactory parser, CalciteCatalogReader catalog,
            RelOptCluster cluster, PangrovaSqlOperatorTable operators) {
        this.parser = parser;
        this.catalog = catalog;
        this.cluster = cluster;
        this.operators = operators;
    }

    static SqlToRelConverter.Config converterConfig(SqlNode validated, boolean explicitTemporal) {
        var config = SqlToRelConverter.config().addRelBuilderConfigTransform(builder -> builder.withBloat(-1));
        if (explicitTemporal || TemporalMatchPlanning.containsMatch(validated)) {
            // Keep expression subqueries explicit so temporal admission can reject
            // them before Calcite rewrites or trims the independent match predicate.
            return config.withDecorrelationEnabled(false).withExpand(false).withTrimUnusedFields(false);
        }
        return config;
    }

    @Override
    public RelRoot expandView(RelDataType rowType, String sql, List<String> schemaPath, List<String> viewPath) {
        var identity = new ViewIdentity(List.copyOf(viewPath == null ? schemaPath : viewPath),
                viewPath == null ? sql : "");
        if (active.contains(identity) || active.size() >= MAX_DEPTH) {
            throw new PlannerException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Recursive or excessively nested view expansion at " + identity.path());
        }
        active.push(identity);
        try {
            var query = parser.parseToSqlNode(sql);
            if (!query.isA(SqlKind.QUERY)) {
                throw new PlannerException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                        "A view definition must be a read-only query");
            }
            var scopedCatalog = catalog.withSchemaPath(schemaPath);
            var validator = PlannerComponentFactory.buildValidator(operators, scopedCatalog, cluster.getTypeFactory());
            var temporal = TemporalMatchPlanning.capture(query);
            var validated = validator.validate(query);
            var converter = new SqlToRelConverter(this, validator, scopedCatalog, cluster,
                    StandardConvertletTable.INSTANCE, converterConfig(validated, temporal.isPresent()));
            var converted = converter.convertQuery(validated, false, false);
            return converted.withRel(TemporalMatchPlanning.bind(converted.rel, temporal));
        } finally {
            active.pop();
        }
    }

    private record ViewIdentity(List<String> path, String anonymousSql) {}
}
