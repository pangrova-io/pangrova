package org.pangrova.coordinator.query.execution.phase;

import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.TableRef;
import org.pangrova.parser.api.ast.expression.ArrayConstructor;
import org.pangrova.parser.api.ast.expression.FunctionCall;
import org.pangrova.parser.api.enums.SortDirection;
import org.pangrova.parser.api.enums.TimeTravelType;
import org.pangrova.parser.syntax.TimeTravelSqlClauses.Analysis;
import org.pangrova.planner.analysis.PlannedQuery;

import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/** Recognizes an ordered, bounded row request without exposing the private scan channel to SQL. */
record StableTakeSql(Analysis projection, List<Long> ids, long version, String ordinal) {
    static Optional<StableTakeSql> match(Analysis analysis) {
        if (!(analysis.statement() instanceof Query query) || query.selectItems().isEmpty()) return Optional.empty();
        var items = query.selectItems();
        if (!(items.get(items.size() - 1) instanceof ExpressionItem last)
                || !(last.expression() instanceof FunctionCall call) || call.name().parts().size() != 1
                || !"stable_take".equalsIgnoreCase(call.name().parts().get(0))) return Optional.empty();
        String ordinal = last.alias().orElseThrow(StableTakeSql::invalid);
        var ids = identifiers(call);
        requireOrder(query, ordinal);
        long version = version(analysis, query);
        var columns = projection(query, ordinal);
        var source = new Analysis(analysis.sql(), columns, analysis.strippedSql(), analysis.references());
        return Optional.of(new StableTakeSql(source, ids, version, ordinal));
    }

    private static List<Long> identifiers(FunctionCall call) {
        if (call.distinct() || call.filter().isPresent() || call.arguments().size() != 1
                || !(call.arguments().get(0) instanceof ArrayConstructor array) || array.elements().isEmpty()
                || array.elements().size() > PlannedQuery.MAX_STABLE_TAKE_ROWS) throw invalid();
        return array.elements().stream().map(StableTakeSql::integer).toList();
    }

    private static void requireOrder(Query query, String ordinal) {
        if (!ordinal.matches("[a-zA-Z_][a-zA-Z_0-9]{0,62}") || query.orderBy().size() != 1) throw invalid();
        var order = query.orderBy().get(0);
        if (order.nullOrdering().isPresent() || order.direction().orElse(SortDirection.ASC) != SortDirection.ASC
                || !ordinal.equals(column(order.expression()))) throw invalid();
    }

    private static long version(Analysis analysis, Query query) {
        if (query.from().size() != 1 || !query.joins().isEmpty()) throw invalid();
        var table = query.from().get(0);
        if (table.name() == null || !table.equals(new TableRef(table.name(), table.timeTravelSpec(), Optional.empty()))
                || analysis.references().size() != 1 || analysis.references().get(0).cte()) throw invalid();
        var snapshot = table.timeTravelSpec().orElseThrow(StableTakeSql::invalid);
        if (snapshot.type() != TimeTravelType.SYSTEM_VERSION) throw invalid();
        long version = integer(snapshot.expression());
        if (version == 0) throw invalid();
        return version;
    }

    private static Query projection(Query query, String ordinal) {
        var items = query.selectItems();
        if (items.size() < 2 || query.distinct() || query.where().isPresent() || !query.groupBy().isEmpty()
                || query.having().isPresent() || query.qualify().isPresent() || !query.windowDefinitions().isEmpty()
                || query.rerankBy().isPresent() || query.offset().isPresent() || query.limit().isPresent()) {
            throw invalid();
        }
        var columns = items.subList(0, items.size() - 1);
        var seen = new HashSet<String>();
        seen.add(ordinal.toLowerCase(Locale.ROOT));
        for (var item : columns) {
            if (!(item instanceof ExpressionItem projected) || projected.alias().isPresent()
                    || !seen.add(column(projected.expression()).toLowerCase(Locale.ROOT))) throw invalid();
        }
        // Preserve the original table and selector. Only visible columns enter authorization.
        return new Query(false, columns, query.from(), List.of(), Optional.empty(), List.of(), Optional.empty(),
                Optional.empty(), List.of(), List.of(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    private static String column(Expression expression) {
        if (!(expression instanceof Identifier id) || id.parts().size() != 1) throw invalid();
        return id.parts().get(0);
    }

    private static long integer(Expression value) {
        if (!(value instanceof Literal literal) || !(literal.value() instanceof LiteralValue.IntegerValue number)
                || number.value() < 0) throw invalid();
        return number.value();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("STABLE_TAKE needs a versioned table, a bounded nonnegative BIGINT array "
                + "and ascending order by its position alias");
    }
}
