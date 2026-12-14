package org.pangrova.coordinator.query.execution;

import org.pangrova.connector.api.metadata.SourceOfficialIndexIntent;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.TableRef;
import org.pangrova.parser.api.ast.expression.ArrayConstructor;
import org.pangrova.parser.api.ast.expression.FunctionCall;
import org.pangrova.parser.api.ast.expression.UnaryMinusExpression;
import org.pangrova.parser.api.enums.SortDirection;
import org.pangrova.protocol.catalog.NativeOfficialIndexReadCodec;
import org.pangrova.protocol.v2.LanceOfficialBm25MatchQuery;
import org.pangrova.protocol.v2.LanceOfficialIndexQuery;
import org.pangrova.protocol.v2.LanceOfficialIndexReadIntent;
import org.pangrova.protocol.v2.LanceOfficialVectorL2Query;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** One explicit ranked source. Only a plain projection is sent to the protected source compiler. */
record OfficialRankedSql(QualifiedTableName table, List<String> columns, String field,
        SourceOfficialIndexIntent.Specification specification, LanceOfficialIndexQuery search) {
    private static final int VECTOR_DIMENSIONS = 4;

    static Optional<OfficialRankedSql> match(Query query) {
        var items = query.selectItems();
        if (items.isEmpty() || !(items.get(items.size() - 1) instanceof ExpressionItem last)
                || !(last.expression() instanceof FunctionCall call) || call.name().parts().size() != 1) {
            return Optional.empty();
        }
        var name = call.name().parts().get(0);
        boolean vector = "lance_ivf_flat_l2".equalsIgnoreCase(name);
        if (!vector && !"lance_bm25".equalsIgnoreCase(name)) return Optional.empty();
        String score = vector ? "_distance" : "_score";
        requireOrder(query, score, vector ? SortDirection.ASC : SortDirection.DESC);
        if (call.distinct() || call.filter().isPresent() || call.arguments().size() != 2
                || !score.equals(last.alias().orElseThrow(OfficialRankedSql::invalid))) throw invalid();
        var table = requireTable(query);
        var field = column(call.arguments().get(0));
        var columns = new ArrayList<String>();
        for (var item : items.subList(0, items.size() - 1)) {
            if (!(item instanceof ExpressionItem projected) || projected.alias().isPresent()) throw invalid();
            var column = column(projected.expression());
            if (columns.contains(column) || column.equals(score)) throw invalid();
            columns.add(column);
        }
        if (!columns.contains(field)) throw invalid();
        var argument = call.arguments().get(1);
        int limit = limit(query);
        var search = LanceOfficialIndexQuery.newBuilder();
        SourceOfficialIndexIntent.Specification spec;
        if (vector) {
            if (!(argument instanceof ArrayConstructor array)
                    || array.elements().size() != VECTOR_DIMENSIONS) throw invalid();
            var values = array.elements().stream().map(OfficialRankedSql::component).toList();
            search.setVector(LanceOfficialVectorL2Query.newBuilder().addAllValues(values).setK(limit));
            spec = new SourceOfficialIndexIntent.IvfFlatL2(VECTOR_DIMENSIONS);
        } else {
            if (!(argument instanceof Literal literal) || !(literal.value() instanceof LiteralValue.StringValue text)
                    || text.value().isBlank()) throw invalid();
            search.setText(LanceOfficialBm25MatchQuery.newBuilder().setText(text.value()).setLimit(limit));
            spec = new SourceOfficialIndexIntent.Utf8Bm25();
        }
        return Optional.of(new OfficialRankedSql(table, List.copyOf(columns), field, spec, search.build()));
    }

    private static void requireOrder(Query query, String score, SortDirection direction) {
        if (query.orderBy().size() != 1) throw invalid();
        var order = query.orderBy().get(0);
        if (order.nullOrdering().isPresent() || order.direction().orElse(SortDirection.ASC) != direction
                || !column(order.expression()).equals(score)) throw invalid();
    }

    private static QualifiedTableName requireTable(Query query) {
        if (query.distinct() || query.from().size() != 1 || !query.joins().isEmpty() || query.where().isPresent()
                || !query.groupBy().isEmpty() || query.having().isPresent() || query.qualify().isPresent()
                || !query.windowDefinitions().isEmpty() || query.rerankBy().isPresent() || query.offset().isPresent()) {
            throw invalid();
        }
        var source = query.from().get(0);
        if (source.name() == null || !source.equals(new TableRef(source.name()))) throw invalid();
        var names = source.name().parts();
        if (names.size() != 3 || !names.stream().allMatch(OfficialRankedSql::simple)) throw invalid();
        return new QualifiedTableName(names.get(0), names.get(1), names.get(2));
    }

    private static int limit(Query query) {
        if (!(query.limit().orElseThrow(OfficialRankedSql::invalid) instanceof Literal literal)
                || !(literal.value() instanceof LiteralValue.IntegerValue limit)
                || limit.value() <= 0 || limit.value() > NativeOfficialIndexReadCodec.MAX_ROWS) throw invalid();
        return Math.toIntExact(limit.value());
    }

    private static float component(Expression expression) {
        boolean negative = expression instanceof UnaryMinusExpression;
        var input = expression instanceof UnaryMinusExpression minus ? minus.operand() : expression;
        if (!(input instanceof Literal literal)) throw invalid();
        float value;
        if (literal.value() instanceof LiteralValue.IntegerValue integer) {
            value = integer.value();
        } else if (literal.value() instanceof LiteralValue.DecimalValue decimal) {
            value = decimal.value().floatValue();
        } else {
            throw invalid();
        }
        if (!Float.isFinite(value)) throw invalid();
        return negative ? -value : value;
    }

    private static String column(Expression value) {
        if (!(value instanceof Identifier name) || name.parts().size() != 1 || !simple(name.parts().get(0))) {
            throw invalid();
        }
        return name.parts().get(0);
    }

    private static boolean simple(String name) {
        return name.matches("[a-z_][a-z0-9_]*");
    }

    String sourceSql() {
        return "SELECT " + String.join(", ", columns) + " FROM " + sourceId();
    }

    private String sourceId() {
        return String.join(".", table.catalog(), table.schema(), table.table());
    }

    LanceOfficialIndexReadIntent intent(int fieldId) {
        return LanceOfficialIndexReadIntent.newBuilder().setSourceId(sourceId()).setFieldId(fieldId)
                .setFieldName(field).setSpec(WorkerNativeDatasetControl.officialIndexSpec(specification))
                .setQuery(search).addAllPhysicalProjection(columns).build();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Expected a direct Lance search with its score order and bounded LIMIT");
    }
}
