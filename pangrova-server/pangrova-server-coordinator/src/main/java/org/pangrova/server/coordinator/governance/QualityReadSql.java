package org.pangrova.server.coordinator.governance;

import org.apache.calcite.avatica.util.Casing;
import org.apache.calcite.sql.SqlDynamicParam;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.dialect.PostgresqlSqlDialect;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.sql.util.SqlShuttle;
import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.exception.GovernanceQueryException;
import org.pangrova.governance.api.quality.QualityQueryResult;
import org.pangrova.governance.api.quality.QualityReadRequest;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.sqlnode.AstToSqlNodeConverter;

import java.util.List;
import java.util.Objects;

/** Constructs quality SELECTs from one parsed scalar expression and exact identifier components. */
final class QualityReadSql {
    private static final String SOURCE = "__pg_quality_source__";
    private static final String PREDICATE = "__pg_quality_predicate__";
    private static final PostgresqlSqlDialect DIALECT = new PostgresqlSqlDialect(PostgresqlSqlDialect.DEFAULT_CONTEXT) {
        @Override
        public void unparseOffsetFetch(SqlWriter writer, SqlNode offset, SqlNode fetch) {
            unparseFetchUsingLimit(writer, offset, fetch);
        }
    };
    private static final SqlParser.Config PARSER = SqlParser.config()
            .withUnquotedCasing(Casing.UNCHANGED).withQuotedCasing(Casing.UNCHANGED);
    private static final org.pangrova.parser.api.syntax.SqlParser EXPRESSION_PARSER = new AntlrSqlParser();

    private QualityReadSql() { }

    /** Parses a single expression; statement escapes and unbound parameters cannot escape the read shape. */
    static String render(QualityReadRequest request) {
        Objects.requireNonNull(request, "request");
        return render(request.catalog(), request.schema(), request.table(), request.expression(), request.type());
    }

    /** CREATE validates SQL before the authority allocates a rule ID. */
    static void validateDefinition(String catalog, String schema, String table, String expression) {
        render(catalog, schema, table, expression, QualityQueryType.COUNTS);
    }

    private static String render(String catalog, String schema, String table, String expression,
            QualityQueryType type) {
        try {
            SqlNode predicate = parsePredicate(expression);
            predicate.accept(new ScalarPredicate());
            String template = type == QualityQueryType.COUNTS
                    ? "SELECT COUNT(*) AS total_rows, COUNT(CASE WHEN (__pg_quality_predicate__) IS NOT TRUE "
                        + "THEN 1 END) AS failed_rows FROM __pg_quality_source__"
                    : "SELECT * FROM __pg_quality_source__ WHERE (__pg_quality_predicate__) IS NOT TRUE LIMIT "
                        + QualityQueryResult.MAX_SAMPLES;
            SqlNode query = SqlParser.create(template, PARSER).parseQuery().accept(new SqlShuttle() {
                @Override
                public SqlNode visit(SqlIdentifier identifier) {
                    if (identifier.isSimple() && identifier.getSimple().equals(PREDICATE)) return predicate;
                    if (identifier.isSimple() && identifier.getSimple().equals(SOURCE)) {
                        return new SqlIdentifier(List.of(catalog, schema, table),
                                SqlParserPos.ZERO);
                    }
                    return super.visit(identifier);
                }
            });
            return query.toSqlString(DIALECT).getSql();
        } catch (SqlParseException | org.pangrova.parser.api.exception.ParseException failure) {
            throw new GovernanceQueryException(expression,
                    "Quality rule requires one SQL expression", failure);
        }
    }

    static org.pangrova.parser.api.ast.Expression expression(String expression) {
        // Use the production grammar. Only extract an expression after verifying that
        // user text has not added any clause to the enclosing SELECT.
        var statement = EXPRESSION_PARSER.parse("SELECT (" + expression + ")");
        if (!(statement instanceof Query query)
                || !isSingleProjection(query) || !isBareExpression(query)) {
            throw new GovernanceQueryException(expression, "Quality rule requires one SQL expression");
        }
        return ((ExpressionItem) query.selectItems().get(0)).expression();
    }

    private static SqlNode parsePredicate(String expression) {
        var parsed = expression(expression);
        try {
            return new AstToSqlNodeConverter().convertExpression(parsed);
        } catch (IllegalArgumentException failure) {
            throw new GovernanceQueryException(expression,
                    "Quality predicate cannot be compiled: " + failure.getMessage(), failure);
        }
    }

    private static boolean isSingleProjection(Query query) {
        return !query.distinct()
                && query.selectItems().size() == 1
                && query.selectItems().get(0) instanceof ExpressionItem item
                && item.alias().isEmpty();
    }

    private static boolean isBareExpression(Query query) {
        return query.from().isEmpty() && query.joins().isEmpty() && !query.where().isPresent()
                && query.groupBy().isEmpty() && !query.having().isPresent()
                && !query.qualify().isPresent() && query.windowDefinitions().isEmpty()
                && query.orderBy().isEmpty() && !query.rerankBy().isPresent()
                && !query.limit().isPresent() && !query.offset().isPresent();
    }

    private static final class ScalarPredicate extends SqlBasicVisitor<Void> {
        @Override
        public Void visit(org.apache.calcite.sql.SqlCall call) {
            if (call.getOperator().isAggregator() || call.getKind() == org.apache.calcite.sql.SqlKind.OVER) {
                throw new GovernanceQueryException(call.toString(), "Quality rules require a row-level predicate");
            }
            return super.visit(call);
        }

        @Override
        public Void visit(SqlDynamicParam parameter) {
            throw new GovernanceQueryException("?", "Persisted quality expressions cannot contain unbound parameters");
        }
    }
}
