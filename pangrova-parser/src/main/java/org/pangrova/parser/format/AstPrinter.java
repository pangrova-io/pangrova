package org.pangrova.parser.format;

import org.pangrova.parser.api.enums.BinaryExpressionOperator;
import org.pangrova.parser.api.enums.SetOperatorType;
import org.pangrova.parser.api.enums.SqlJoinType;
import org.pangrova.parser.api.enums.TableFunctionType;
import org.pangrova.parser.api.ast.AllColumns;
import org.pangrova.parser.api.ast.CteQuery;
import org.pangrova.parser.api.ast.CubeGroupBy;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.expression.DefaultValueExpression;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.GroupByExpression;
import org.pangrova.parser.api.ast.GroupByItem;
import org.pangrova.parser.api.ast.GroupingSets;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.SystemTableReference;
import org.pangrova.parser.api.ast.JoinClause;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.ast.NamedWindow;
import org.pangrova.parser.api.ast.PivotClause;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.RerankClause;
import org.pangrova.parser.api.ast.RollupGroupBy;
import org.pangrova.parser.api.ast.SelectItem;
import org.pangrova.parser.api.ast.SetQuery;
import org.pangrova.parser.api.ast.SortItem;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.TableRef;
import org.pangrova.parser.api.ast.TimeTravelSpec;
import org.pangrova.parser.api.ast.UnpivotClause;
import org.pangrova.parser.api.ast.ValuesTable;
import org.pangrova.parser.api.ast.WindowSpec;
import org.pangrova.parser.api.ast.expression.ArrayConstructor;
import org.pangrova.parser.api.ast.expression.BinaryExpression;
import org.pangrova.parser.api.ast.expression.CaseExpression;
import org.pangrova.parser.api.ast.expression.CastExpression;
import org.pangrova.parser.api.ast.expression.ExistsExpression;
import org.pangrova.parser.api.ast.expression.ExtractExpression;
import org.pangrova.parser.api.ast.expression.FunctionCall;
import org.pangrova.parser.api.ast.expression.InExpression;
import org.pangrova.parser.api.ast.expression.InSubqueryExpression;
import org.pangrova.parser.api.ast.expression.IsNullExpression;
import org.pangrova.parser.api.ast.expression.TruthTestExpression;
import org.pangrova.parser.api.ast.expression.LikeExpression;
import org.pangrova.parser.api.ast.expression.MapConstructor;
import org.pangrova.parser.api.ast.expression.NotExpression;
import org.pangrova.parser.api.ast.expression.NotInExpression;
import org.pangrova.parser.api.ast.expression.NotInSubqueryExpression;
import org.pangrova.parser.api.ast.RerankClause.RerankStrategy;
import org.pangrova.parser.api.ast.expression.StarFunctionCall;
import org.pangrova.parser.api.ast.expression.StructConstructor;
import org.pangrova.parser.api.ast.expression.SubstringExpression;
import org.pangrova.parser.api.ast.expression.SubscriptExpression;
import org.pangrova.parser.api.ast.expression.SubqueryExpression;
import org.pangrova.parser.api.ast.expression.BetweenExpression;
import org.pangrova.parser.api.ast.expression.UnaryMinusExpression;
import org.pangrova.parser.api.ast.expression.WindowedFunctionCall;
import org.pangrova.parser.api.ast.statement.maintenance.AnalyzeStatement;
import org.pangrova.parser.api.ast.statement.maintenance.CompactStatement;
import org.pangrova.parser.api.ast.statement.maintenance.OptimizeStatement;
import org.pangrova.parser.api.ast.statement.maintenance.VacuumStatement;

import org.pangrova.parser.lexical.ReservedWordPolicy;

import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Formats AST nodes back into valid SQL text (pretty printer).
 * Supports round-trip: parse(print(ast)) == ast.
 *
 * <p>Statement dispatch is split: query/set/CTE live here;
 * DDL, DML, Dynamic Table, and Show/Describe are in {@link StatementPrinter}.</p>
 */
public final class AstPrinter {

    private final StatementPrinter stmtPrinter = new StatementPrinter(this);

    private final Map<Class<? extends Statement>, Function<Statement, String>> stmtDispatch =
            buildStmtDispatch();

    private Map<Class<? extends Statement>, Function<Statement, String>> buildStmtDispatch() {
        var map = new HashMap<Class<? extends Statement>, Function<Statement, String>>();
        // Query-level statements stay in AstPrinter
        map.put(Query.class, s -> printQuery((Query) s));
        map.put(CompactStatement.class, s -> "COMPACT " + printId(((CompactStatement) s).tableName()));
        map.put(OptimizeStatement.class, s -> "OPTIMIZE " + printId(((OptimizeStatement) s).tableName()));
        map.put(VacuumStatement.class, s -> "VACUUM " + printId(((VacuumStatement) s).tableName()));
        map.put(AnalyzeStatement.class, s -> "ANALYZE TABLE "
                + printId(((AnalyzeStatement) s).tableName()));
        map.put(SetQuery.class, s -> printSetQuery((SetQuery) s));
        map.put(CteQuery.class, s -> printCteQuery((CteQuery) s));
        // DDL, DML, Dynamic Table, Show/Describe delegated to StatementPrinter
        map.putAll(stmtPrinter.buildDispatch());
        return Map.copyOf(map);
    }

    public String print(Statement stmt) {
        Function<Statement, String> handler = stmtDispatch.get(stmt.getClass());
        if (handler != null) return handler.apply(stmt);
        throw new IllegalArgumentException("Unknown statement: " + stmt.getClass());
    }

    // ── Query printers (kept here — expression-heavy) ──

    String printQuery(Query q) {
        var sb = new StringBuilder("SELECT ");
        if (q.distinct()) sb.append("DISTINCT ");
        sb.append(joinItems(q.selectItems()));
        appendListClause(sb, " FROM ", q.from(), this::joinTableRefs);
        for (JoinClause join : q.joins()) {
            if (join.temporalMatch().isPresent()) {
                appendTemporalJoin(sb, join);
                continue;
            }
            sb.append(' ').append(joinTypeText(join.joinType())).append(" JOIN ");
            sb.append(printRef(join.right()));
            join.condition().ifPresent(c -> sb.append(" ON ").append(printExpr(c)));
            if (!join.usingColumns().isEmpty()) {
                sb.append(" USING (").append(joinIdentifiers(join.usingColumns())).append(')');
            }
        }
        q.where().ifPresent(w -> sb.append(" WHERE ").append(printExpr(w)));
        appendListClause(sb, " GROUP BY ", q.groupBy(), this::joinGroupByItems);
        q.having().ifPresent(h -> sb.append(" HAVING ").append(printExpr(h)));
        q.qualify().ifPresent(qf -> sb.append(" QUALIFY ").append(printExpr(qf)));
        appendListClause(sb, " WINDOW ", q.windowDefinitions(), this::joinWindowDefinitions);
        appendListClause(sb, " ORDER BY ", q.orderBy(), this::joinSortItems);
        q.rerankBy().ifPresent(r -> sb.append(" RERANK BY ").append(printRerankClause(r)));
        appendPagination(sb, q.limit(), q.offset());
        return sb.toString();
    }

    private void appendTemporalJoin(StringBuilder sb, JoinClause join) {
        var match = join.temporalMatch().orElseThrow();
        sb.append(join.joinType() == SqlJoinType.LEFT ? " LEFT ASOF JOIN " : " ASOF JOIN ");
        sb.append(printRef(join.right()))
                .append(" MATCH_CONDITION (").append(printExpr(match.matchTime())).append(')')
                .append(" ON ").append(printExpr(join.condition().orElseThrow()))
                .append(" TOLERANCE_NS ").append(match.toleranceNs())
                .append(" TIE_BREAK BY (").append(printId(match.observationSequence()))
                .append(", ").append(printId(match.observationId())).append(')');
        if (match.nearest()) sb.append(" MODE NEAREST");
        match.resourceBudget().ifPresent(budget -> {
            sb.append(" RESOURCE_BUDGET (").append(budget.rows()).append(", ").append(budget.bytes()).append(')');
            budget.bucketWidthNs().ifPresent(width -> sb.append(" TIME_BUCKET_NS ").append(width));
        });
    }

    private static String joinTypeText(SqlJoinType type) {
        return switch (type) {
            case INNER -> "INNER";
            case LEFT -> "LEFT";
            case RIGHT -> "RIGHT";
            case FULL -> "FULL OUTER";
            case CROSS -> "CROSS";
            case COMMA -> ",";
        };
    }

    private String printRerankClause(RerankClause clause) {
        var sb = new StringBuilder(printRerankStrategy(clause.strategy()));
        if (!clause.onColumns().isEmpty()) {
            sb.append(" ON (");
            sb.append(clause.onColumns().stream()
                    .map(this::printId)
                    .collect(Collectors.joining(", ")));
            sb.append(')');
        }
        return sb.toString();
    }

    private String printRerankStrategy(RerankStrategy strategy) {
        if (strategy instanceof RerankClause.RrfStrategy rrf) {
            return "rrf(" + printExpr(rrf.k()) + ")";
        }
        if (strategy instanceof RerankClause.LinearCombinationStrategy lc) {
            return "linear_combination(" + printExpr(lc.weight1()) + ", " + printExpr(lc.weight2()) + ")";
        }
        if (strategy instanceof RerankClause.CrossEncoderStrategy ce) {
            return "cross_encoder('" + ce.modelName() + "', " + printExpr(ce.topN()) + ")";
        }
        if (strategy instanceof RerankClause.CascadeStrategy cascade) {
            return "cascade(" + cascade.stages().stream()
                    .map(this::printRerankStrategy)
                    .collect(Collectors.joining(", ")) + ")";
        }
        throw new IllegalArgumentException("Unknown rerank strategy: " + strategy);
    }

    private <T> void appendListClause(StringBuilder sb, String keyword,
                                       List<T> items, Function<List<T>, String> formatter) {
        if (!items.isEmpty()) {
            sb.append(keyword).append(formatter.apply(items));
        }
    }

    String printSetQuery(SetQuery sq) {
        var sb = new StringBuilder();
        for (int i = 0; i < sq.queries().size(); i++) {
            if (i > 0) {
                sb.append(' ').append(setOpText(sq.operators().get(i - 1))).append(' ');
            }
            sb.append(printQuery(sq.queries().get(i)));
        }
        appendListClause(sb, " ORDER BY ", sq.orderBy(), this::joinSortItems);
        appendPagination(sb, sq.limit(), sq.offset());
        return sb.toString();
    }

    private void appendPagination(StringBuilder sb, Optional<Expression> limit, Optional<Expression> offset) {
        limit.ifPresent(value -> sb.append(" LIMIT ").append(printExpr(value)));
        offset.ifPresent(value -> sb.append(" OFFSET ").append(printExpr(value)));
    }

    private String printCteQuery(CteQuery cte) {
        var sb = new StringBuilder(cte.recursive() ? "WITH RECURSIVE " : "WITH ");
        for (int i = 0; i < cte.ctes().size(); i++) {
            if (i > 0) sb.append(", ");
            appendCteDefinition(sb, cte.ctes().get(i));
        }
        sb.append(' ').append(print(cte.body()));
        return sb.toString();
    }

    private void appendCteDefinition(StringBuilder sb, CteQuery.CteDefinition definition) {
        sb.append(quote(definition.name()));
        if (!definition.columnList().isEmpty()) {
            sb.append('(').append(joinIdentifiers(definition.columnList())).append(')');
        }
        sb.append(" AS (").append(print(definition.query())).append(')');
        definition.searchClause().ifPresent(search -> {
            String prefix = switch (search.order()) {
                case DEPTH_FIRST -> " SEARCH DEPTH FIRST BY ";
                case BREADTH_FIRST -> " SEARCH BREADTH FIRST BY ";
            };
            sb.append(prefix).append(joinSortItems(search.orderBy())).append(" SET ")
                    .append(quote(search.sequenceColumn()));
        });
        definition.cycleClause().ifPresent(cycle -> sb.append(" CYCLE ")
                .append(joinIdentifiers(cycle.cycleColumns()))
                .append(" SET ").append(quote(cycle.cycleMarkColumn()))
                .append(" TO ").append(printLiteralValue(cycle.cycleValue()))
                .append(" DEFAULT ").append(printLiteralValue(cycle.noCycleValue()))
                .append(" USING ").append(quote(cycle.pathColumn())));
    }

    private String joinIdentifiers(List<String> identifiers) {
        return identifiers.stream().map(this::quote).collect(Collectors.joining(", "));
    }

    private String setOpText(SetOperatorType op) {
        return switch (op) {
            case UNION_ALL -> "UNION ALL";
            case UNION_DISTINCT -> "UNION";
            case INTERSECT -> "INTERSECT";
            case EXCEPT -> "EXCEPT";
        };
    }

    // ── Expression printer ──

    private final Map<Class<? extends Expression>, Function<Expression, String>> exprDispatch =
            buildExprDispatch();

    private Map<Class<? extends Expression>, Function<Expression, String>> buildExprDispatch() {
        return Map.ofEntries(
                Map.entry(Literal.class, e -> printLiteral((Literal) e)),
                Map.entry(DefaultValueExpression.class, e -> "DEFAULT"),
                Map.entry(Identifier.class, e -> printId((Identifier) e)),
                Map.entry(BinaryExpression.class, e -> printBinary((BinaryExpression) e)),
                Map.entry(FunctionCall.class, e -> printFn((FunctionCall) e)),
                Map.entry(NotExpression.class, e -> "NOT " + wrap(((NotExpression) e).expression())),
                Map.entry(CastExpression.class, e -> printCast((CastExpression) e)),
                Map.entry(InExpression.class, e -> printIn((InExpression) e)),
                Map.entry(NotInExpression.class, e -> printNotIn((NotInExpression) e)),
                Map.entry(InSubqueryExpression.class, e -> printInSubquery((InSubqueryExpression) e)),
                Map.entry(NotInSubqueryExpression.class, e -> printNotInSubquery((NotInSubqueryExpression) e)),
                Map.entry(BetweenExpression.class, e -> printBetween((BetweenExpression) e)),
                Map.entry(CaseExpression.class, e -> printCase((CaseExpression) e)),
                Map.entry(ExistsExpression.class, e -> printExists((ExistsExpression) e)),
                Map.entry(SubqueryExpression.class, e -> printSubquery((SubqueryExpression) e)),
                Map.entry(WindowedFunctionCall.class, e -> printWindowedFn((WindowedFunctionCall) e)),
                Map.entry(StarFunctionCall.class, e -> printStarFn((StarFunctionCall) e)),
                Map.entry(LikeExpression.class, e -> printLike((LikeExpression) e)),
                Map.entry(IsNullExpression.class, e -> printIsNull((IsNullExpression) e)),
                Map.entry(TruthTestExpression.class, e -> printTruthTest((TruthTestExpression) e)),
                Map.entry(UnaryMinusExpression.class, e -> printUnaryMinus((UnaryMinusExpression) e)),
                Map.entry(ExtractExpression.class, e -> printExtract((ExtractExpression) e)),
                Map.entry(SubstringExpression.class, e -> printSubstringExpr((SubstringExpression) e)),
                Map.entry(SubscriptExpression.class, e -> printSubscript((SubscriptExpression) e)),
                Map.entry(ArrayConstructor.class, e -> printArrayConstructor((ArrayConstructor) e)),
                Map.entry(MapConstructor.class, e -> printMapConstructor((MapConstructor) e)),
                Map.entry(StructConstructor.class, e -> printStructConstructor((StructConstructor) e))
        );
    }

    public String print(Expression expression) {
        return printExpr(expression);
    }

    String printExpr(Expression expr) {
        var handler = exprDispatch.get(expr.getClass());
        if (handler != null) return handler.apply(expr);
        throw new IllegalArgumentException("Unknown expression: " + expr.getClass());
    }

    private final Map<Class<? extends LiteralValue>, Function<LiteralValue, String>> literalDispatch =
            buildLiteralDispatch();

    private Map<Class<? extends LiteralValue>, Function<LiteralValue, String>> buildLiteralDispatch() {
        var map = new java.util.HashMap<Class<? extends LiteralValue>, Function<LiteralValue, String>>();
        map.put(LiteralValue.IntegerValue.class, v -> String.valueOf(((LiteralValue.IntegerValue) v).value()));
        map.put(LiteralValue.DecimalValue.class, v -> ((LiteralValue.DecimalValue) v).value().toPlainString());
        map.put(LiteralValue.StringValue.class, v -> "'" + ((LiteralValue.StringValue) v).value().replace("'",
                "''") + "'");
        map.put(LiteralValue.BooleanValue.class, v -> ((LiteralValue.BooleanValue) v).value() ? "TRUE" : "FALSE");
        map.put(LiteralValue.NullValue.class, v -> "NULL");
        map.put(LiteralValue.DateValue.class, v -> "DATE '" + ((LiteralValue.DateValue) v).value() + "'");
        map.put(LiteralValue.TimeValue.class, v -> "TIME '" + ((LiteralValue.TimeValue) v).value() + "'");
        map.put(LiteralValue.UuidValue.class, v -> "UUID '" + ((LiteralValue.UuidValue) v).value() + "'");
        map.put(LiteralValue.TimestampValue.class, v -> "TIMESTAMP '" + ((LiteralValue.TimestampValue) v).value()
                + "'");
        map.put(LiteralValue.TimestampWithTimeZoneValue.class, v -> "TIMESTAMP WITH TIME ZONE '" + ((
                LiteralValue.TimestampWithTimeZoneValue) v).value() + "'");
        map.put(LiteralValue.IntervalValue.class, v -> {
            var iv = (LiteralValue.IntervalValue) v;
            var sb = new StringBuilder("INTERVAL '").append(iv.expression()).append("' ").append(iv.fromUnit());
            if (iv.isRange()) {
                sb.append(" TO ").append(iv.toUnit());
            }
            return sb.toString();
        });
        map.put(LiteralValue.BinaryHexValue.class, v -> "X'" + ((LiteralValue.BinaryHexValue) v).hexDigits() + "'");
        return Map.copyOf(map);
    }

    String printLiteral(Literal lit) {
        return printLiteralValue(lit.value());
    }

    private String printLiteralValue(LiteralValue value) {
        var handler = literalDispatch.get(value.getClass());
        if (handler != null) return handler.apply(value);
        throw new IllegalArgumentException("Unknown literal type: " + value.getClass());
    }

    String printId(Identifier id) {
        return id.parts().stream().map(this::quote).collect(Collectors.joining("."));
    }

    /** The decorated final component must round-trip as one unquoted DOLLAR_IDENTIFIER token. */
    String printSystemTableReference(SystemTableReference reference) {
        var parts = reference.baseTable().parts();
        if (parts.isEmpty()) throw new IllegalArgumentException("Metadata relation requires a base table");
        String base = parts.get(parts.size() - 1);
        String suffix = reference.systemTableName();
        if (!base.matches("[a-zA-Z_][a-zA-Z0-9_]*") || !suffix.matches("[a-zA-Z_][a-zA-Z0-9_]*")) {
            throw new IllegalArgumentException("Metadata relation cannot be represented by decorated SQL syntax");
        }
        var components = new java.util.ArrayList<String>();
        parts.subList(0, parts.size() - 1).forEach(part -> components.add(quote(part)));
        components.add(base + "$" + suffix);
        return String.join(".", components);
    }

    private String printBinary(BinaryExpression bin) {
        return wrap(bin.left()) + " " + opSymbol(bin.operator()) + " " + wrap(bin.right());
    }

    private String wrap(Expression expr) {
        if (expr instanceof BinaryExpression || expr instanceof NotExpression) {
            return "(" + printExpr(expr) + ")";
        }
        return printExpr(expr);
    }

    private String printFn(FunctionCall fn) {
        String distinctPrefix = fn.distinct() ? "DISTINCT " : "";
        var sb = new StringBuilder(printId(fn.name())).append('(')
                .append(distinctPrefix).append(joinExprs(fn.arguments())).append(')');
        appendAggregateFilter(sb, fn.filter());
        return sb.toString();
    }

    private String printCast(CastExpression cast) {
        return "CAST(" + printExpr(cast.operand()) + " AS " + cast.targetType().toCanonicalString() + ")";
    }

    private String printIn(InExpression in) {
        return printExpr(in.value()) + " IN (" + joinExprs(in.list()) + ")";
    }

    private String printNotIn(NotInExpression notIn) {
        return printExpr(notIn.value()) + " NOT IN (" + joinExprs(notIn.list()) + ")";
    }

    private String printInSubquery(InSubqueryExpression in) {
        return printExpr(in.value()) + " IN (" + printQuery(in.subquery()) + ")";
    }

    private String printNotInSubquery(NotInSubqueryExpression notIn) {
        return printExpr(notIn.value()) + " NOT IN (" + printQuery(notIn.subquery()) + ")";
    }

    private String printBetween(BetweenExpression between) {
        return printExpr(between.value()) + " BETWEEN " + printExpr(between.low())
                + " AND " + printExpr(between.high());
    }

    private String printCase(CaseExpression caseExpr) {
        var sb = new StringBuilder("CASE");
        caseExpr.operand().ifPresent(op -> sb.append(" ").append(printExpr(op)));
        for (var when : caseExpr.whenClauses()) {
            sb.append(" WHEN ").append(printExpr(when.condition()))
              .append(" THEN ").append(printExpr(when.result()));
        }
        caseExpr.elseResult().ifPresent(el -> sb.append(" ELSE ").append(printExpr(el)));
        sb.append(" END");
        return sb.toString();
    }

    private String printExists(ExistsExpression exists) {
        return "EXISTS (" + printQuery(exists.subquery()) + ")";
    }

    private String printSubquery(SubqueryExpression subquery) {
        return "(" + printQuery(subquery.subquery()) + ")";
    }

    private String printWindowedFn(WindowedFunctionCall wfn) {
        String distinctPrefix = wfn.distinct() ? "DISTINCT " : "";
        return printId(wfn.name()) + "(" + distinctPrefix + joinExprs(wfn.arguments()) + ")"
                + printOver(wfn.window());
    }

    private String printStarFn(StarFunctionCall sfn) {
        var sb = new StringBuilder(printId(sfn.name())).append("(*)");
        appendAggregateFilter(sb, sfn.filter());
        sfn.window().ifPresent(window -> sb.append(printOver(window)));
        return sb.toString();
    }

    private void appendAggregateFilter(StringBuilder sb, Optional<Expression> filter) {
        filter.ifPresent(predicate -> sb.append(" FILTER (WHERE ").append(printExpr(predicate)).append(')'));
    }

    private String printOver(WindowSpec spec) {
        return spec.windowName().map(name -> " OVER " + quote(name))
                .orElseGet(() -> " OVER (" + printWindowSpec(spec) + ")");
    }

    private String joinWindowDefinitions(List<NamedWindow> definitions) {
        return definitions.stream().map(window -> quote(window.name()) + " AS ("
                + printWindowSpec(new WindowSpec(Optional.empty(), window.partitionBy(), window.orderBy(),
                        window.frame())) + ")")
                .collect(Collectors.joining(", "));
    }

    private String printWindowSpec(WindowSpec spec) {
        var sb = new StringBuilder();
        if (!spec.partitionBy().isEmpty()) {
            sb.append("PARTITION BY ").append(joinExprs(spec.partitionBy()));
        }
        if (!spec.orderBy().isEmpty()) {
            if (!sb.isEmpty()) sb.append(" ");
            sb.append("ORDER BY ").append(joinSortItems(spec.orderBy()));
        }
        spec.frame().ifPresent(frame -> {
            if (!sb.isEmpty()) sb.append(" ");
            sb.append(frame.frameType().name()).append(" BETWEEN ").append(printFrameBound(frame.lowerBound()))
              .append(" AND ").append(printFrameBound(frame.upperBound()));
        });
        return sb.toString();
    }

    private String printFrameBound(WindowSpec.FrameBound bound) {
        return switch (bound.type()) {
            case UNBOUNDED_PRECEDING -> "UNBOUNDED PRECEDING";
            case UNBOUNDED_FOLLOWING -> "UNBOUNDED FOLLOWING";
            case CURRENT_ROW -> "CURRENT ROW";
            case EXPR_PRECEDING -> bound.offset().map(this::printExpr).orElse("0") + " PRECEDING";
            case EXPR_FOLLOWING -> bound.offset().map(this::printExpr).orElse("0") + " FOLLOWING";
        };
    }

    private String printLike(LikeExpression like) {
        return printExpr(like.value()) + " LIKE " + printExpr(like.pattern());
    }

    private String printIsNull(IsNullExpression isNull) {
        return wrap(isNull.operand()) + (isNull.negated() ? " IS NOT NULL" : " IS NULL");
    }

    private String printTruthTest(TruthTestExpression truth) {
        return "(" + printExpr(truth.operand()) + ") IS " + (truth.negated() ? "NOT " : "") + truth.value().name();
    }

    private String printUnaryMinus(UnaryMinusExpression unary) {
        return "-" + wrap(unary.operand());
    }

    private String printExtract(ExtractExpression ext) {
        return "EXTRACT(" + ext.field() + " FROM " + printExpr(ext.source()) + ")";
    }

    private String printSubstringExpr(SubstringExpression sub) {
        return "SUBSTRING(" + printExpr(sub.source()) + " FROM " + printExpr(sub.start())
                + " FOR " + printExpr(sub.length()) + ")";
    }

    private String printSubscript(SubscriptExpression expression) {
        // Bracket access binds more tightly than its base may; keep the original grouping.
        return "(" + printExpr(expression.base()) + ")[" + printExpr(expression.index()) + "]";
    }

    private String printMapConstructor(MapConstructor map) {
        return "MAP[" + joinExprs(map.entries()) + "]";
    }

    private String printArrayConstructor(ArrayConstructor array) {
        return "ARRAY[" + joinExprs(array.elements()) + "]";
    }

    private String printStructConstructor(StructConstructor struct) {
        String fields = struct.fields().stream()
                .map(f -> f.name()
                        .map(n -> quote(n) + " => " + printExpr(f.value()))
                        .orElseGet(() -> printExpr(f.value())))
                .collect(Collectors.joining(", "));
        return "ROW(" + fields + ")";
    }

    // ── Collection helpers ──

    String joinItems(List<SelectItem> items) {
        return items.stream().map(this::printItem).collect(Collectors.joining(", "));
    }

    private String printItem(SelectItem item) {
        if (item instanceof AllColumns) return "*";
        if (item instanceof ExpressionItem ei) {
            String s = printExpr(ei.expression());
            return ei.alias().map(a -> s + " AS " + quote(a)).orElse(s);
        }
        throw new IllegalArgumentException("Unknown select item: " + item.getClass());
    }

    private String joinTableRefs(List<TableRef> refs) {
        return refs.stream().map(this::printRef).collect(Collectors.joining(", "));
    }

    String printRef(TableRef ref) {
        if (ref.isValues()) {
            ValuesTable values = ref.valuesTable().orElseThrow();
            String rows = values.rows().stream()
                    .map(row -> "(" + row.stream().map(this::printExpr)
                            .collect(Collectors.joining(", ")) + ")")
                    .collect(Collectors.joining(", "));
            var sb = new StringBuilder("(VALUES ").append(rows).append(")");
            ref.alias().ifPresent(alias -> sb.append(" AS ").append(quote(alias)));
            if (!values.columnAliases().isEmpty()) {
                sb.append("(").append(values.columnAliases().stream()
                        .map(this::quote).collect(Collectors.joining(", "))).append(")");
            }
            return sb.toString();
        }
        if (ref.isTableFunction()) {
            return printTableFunctionRef(ref);
        }
        if (ref.isDerived()) {
            var sb = new StringBuilder();
            if (ref.lateral()) {
                sb.append("LATERAL ");
            }
            sb.append("(").append(print(ref.subquery().orElseThrow())).append(")");
            ref.alias().ifPresent(a -> sb.append(" AS ").append(quote(a)));
            return sb.toString();
        }
        if (ref.isSystemTable()) {
            var sysRef = ref.systemTableRef().orElseThrow();
            var sb = new StringBuilder(printSystemTableReference(sysRef));
            ref.timeTravelSpec().ifPresent(tt -> sb.append(" ").append(printTimeTravel(tt)));
            ref.alias().ifPresent(a -> sb.append(" AS ").append(quote(a)));
            return sb.toString();
        }
        var sb = new StringBuilder(printId(ref.name()));
        ref.timeTravelSpec().ifPresent(tt -> sb.append(" ").append(printTimeTravel(tt)));
        ref.tableSample().ifPresent(sample -> {
            sb.append(" TABLESAMPLE ").append(sample.method().name()).append('(')
                    .append(printExpr(sample.percentage())).append(')');
            sample.seed().ifPresent(seed -> sb.append(" REPEATABLE(").append(printExpr(seed)).append(')'));
        });
        ref.pivotClause().ifPresent(pivot -> sb.append(' ').append(printPivot(pivot)));
        ref.unpivotClause().ifPresent(unpivot -> sb.append(' ').append(printUnpivot(unpivot)));
        ref.alias().ifPresent(a -> sb.append(" AS ").append(quote(a)));
        return sb.toString();
    }

    private String printTableFunctionRef(TableRef ref) {
        var function = ref.tableFunctionRef().orElseThrow();
        var sb = new StringBuilder();
        if (function.functionType() == TableFunctionType.UNNEST
                || function.functionType() == TableFunctionType.UNNEST_WITH_ORDINALITY) {
            sb.append("UNNEST(").append(printExpr(function.argument())).append(")");
            if (function.functionType() == TableFunctionType.UNNEST_WITH_ORDINALITY) {
                sb.append(" WITH ORDINALITY");
            }
        } else if (function.functionType() == TableFunctionType.GENERATE_SERIES) {
            if (ref.lateral()) sb.append("LATERAL TABLE(");
            sb.append("GENERATE_SERIES(").append(printExpr(function.argument()));
            function.endArgument().ifPresent(end -> sb.append(", ").append(printExpr(end)));
            function.stepArgument().ifPresent(step -> sb.append(", ").append(printExpr(step)));
            sb.append(')');
            if (ref.lateral()) sb.append(')');
        } else {
            if (ref.lateral()) {
                sb.append("LATERAL ");
            }
            sb.append("TABLE(").append(function.functionType().name());
            sb.append("(").append(printExpr(function.argument()));
            function.endArgument().ifPresent(end -> sb.append(", ").append(printExpr(end)));
            sb.append("))");
        }
        function.alias().ifPresent(alias -> {
            sb.append(" AS ").append(quote(alias));
            if (!function.columnAliases().isEmpty()) {
                sb.append("(").append(joinIdentifiers(function.columnAliases())).append(")");
            }
        });
        return sb.toString();
    }

    private String printPivot(PivotClause pivot) {
        String aggregates = pivot.aggregates().stream().map(aggregate -> printId(aggregate.function())
                        + "(" + printExpr(aggregate.argument()) + ")"
                        + aggregate.alias().map(alias -> " AS " + quote(alias)).orElse(""))
                .collect(Collectors.joining(", "));
        String values = pivot.inValues().stream().map(value -> printExpr(value.value())
                        + value.alias().map(alias -> " AS " + quote(alias)).orElse(""))
                .collect(Collectors.joining(", "));
        return "PIVOT (" + aggregates + " FOR " + printId(pivot.forColumn()) + " IN (" + values + "))";
    }

    private String printUnpivot(UnpivotClause unpivot) {
        String columns = unpivot.sourceColumns().stream().map(column -> printId(column.column())
                        + column.alias().map(label -> " AS " + printLiteral(Literal.ofString(label))).orElse(""))
                .collect(Collectors.joining(", "));
        return "UNPIVOT " + unpivot.nullHandling().name() + " NULLS (" + printId(unpivot.valueColumn())
                + " FOR " + printId(unpivot.nameColumn()) + " IN (" + columns + "))";
    }

    private String printTimeTravel(TimeTravelSpec tt) {
        return switch (tt.type()) {
            case SYSTEM_TIME -> "FOR SYSTEM_TIME AS OF " + printExpr(tt.expression());
            case SYSTEM_VERSION -> "FOR SYSTEM_VERSION AS OF " + printExpr(tt.expression());
            case BRANCH -> "VERSION AS OF BRANCH '" + tt.refName() + "'";
            case TAG -> "VERSION AS OF TAG '" + tt.refName() + "'";
        };
    }

    String joinSortItems(List<SortItem> items) {
        return items.stream().map(this::printSort).collect(Collectors.joining(", "));
    }

    private String printSort(SortItem item) {
        var sb = new StringBuilder(printExpr(item.expression()));
        item.direction().ifPresent(direction -> sb.append(' ').append(direction.name()));
        item.nullOrdering().ifPresent(ordering -> sb.append(" NULLS ").append(ordering.name()));
        return sb.toString();
    }

    String joinExprs(List<Expression> exprs) {
        return exprs.stream().map(this::printExpr).collect(Collectors.joining(", "));
    }

    private String joinGroupByItems(List<GroupByItem> items) {
        return items.stream().map(this::printGroupByItem).collect(Collectors.joining(", "));
    }

    private String printGroupByItem(GroupByItem item) {
        if (item instanceof GroupByExpression gbe) {
            return printExpr(gbe.expression());
        }
        if (item instanceof GroupingSets gs) {
            return "GROUPING SETS ("
                    + gs.sets().stream()
                        .map(set -> set.isEmpty()
                                ? "()"
                                : "(" + set.stream().map(this::printExpr).collect(Collectors.joining(", ")) + ")")
                        .collect(Collectors.joining(", "))
                    + ")";
        }
        if (item instanceof CubeGroupBy cube) {
            return "CUBE(" + joinExprs(cube.columns()) + ")";
        }
        if (item instanceof RollupGroupBy rollup) {
            return "ROLLUP(" + joinExprs(rollup.columns()) + ")";
        }
        throw new IllegalArgumentException("Unknown GroupByItem type: " + item.getClass().getSimpleName());
    }

    String printProps(Map<String, Literal> props) {
        return props.entrySet().stream()
                .map(e -> quote(e.getKey()) + " = " + printLiteral(e.getValue()))
                .collect(Collectors.joining(", "));
    }

    // ── Enum helpers ──

    private String opSymbol(BinaryExpressionOperator op) {
        return switch (op) {
            case ADD -> "+";
            case SUBTRACT -> "-";
            case MULTIPLY -> "*";
            case DIVIDE -> "/";
            case MODULO -> "%";
            case CONCAT -> "||";
            case EQUAL -> "=";
            case NOT_EQUAL -> "<>";
            case LESS_THAN -> "<";
            case GREATER_THAN -> ">";
            case LESS_THAN_OR_EQUAL -> "<=";
            case GREATER_THAN_OR_EQUAL -> ">=";
            case AND -> "AND";
            case OR -> "OR";
        };
    }

    // ── Identifier quoting ──

    String quote(String name) {
        return needsQuoting(name) ? "\"" + name.replace("\"", "\"\"") + "\"" : name;
    }

    private static final Pattern SIMPLE_IDENTIFIER = Pattern.compile("[a-zA-Z_][a-zA-Z0-9_]*");

    private boolean needsQuoting(String name) {
        return !SIMPLE_IDENTIFIER.matcher(name).matches() || ReservedWordPolicy.INSTANCE.isReserved(name);
    }
}
