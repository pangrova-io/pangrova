package org.pangrova.planner.sqlnode;

import org.pangrova.parser.api.enums.NullOrdering;
import org.pangrova.parser.api.enums.SetOperatorType;
import org.pangrova.parser.api.enums.SortDirection;
import org.pangrova.parser.api.enums.SqlJoinType;
import org.pangrova.parser.api.enums.TableFunctionType;
import org.pangrova.parser.api.enums.UnpivotNullHandling;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.planner.api.exception.PlannerException;
import org.pangrova.parser.api.ast.AllColumns;
import org.pangrova.parser.api.ast.CteQuery;
import org.pangrova.parser.api.ast.CubeGroupBy;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.GroupByExpression;
import org.pangrova.parser.api.ast.GroupByItem;
import org.pangrova.parser.api.ast.GroupingSets;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.JoinClause;
import org.pangrova.parser.api.ast.PivotClause;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.RollupGroupBy;
import org.pangrova.parser.api.ast.SelectItem;
import org.pangrova.parser.api.ast.SetQuery;
import org.pangrova.parser.api.ast.SortItem;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.TableFunctionRef;
import org.pangrova.parser.api.ast.TableRef;
import org.pangrova.parser.api.ast.TimeTravelSpec;
import org.pangrova.parser.api.ast.UnpivotClause;
import org.apache.calcite.sql.JoinConditionType;
import org.apache.calcite.sql.JoinType;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlJoin;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlOrderBy;
import org.apache.calcite.sql.SqlPivot;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlSelectKeyword;
import org.apache.calcite.sql.SqlSnapshot;
import org.apache.calcite.sql.SqlStarExclude;
import org.apache.calcite.sql.SqlUnnestOperator;
import org.apache.calcite.sql.SqlUnpivot;
import org.apache.calcite.sql.SqlUnresolvedFunction;
import org.apache.calcite.sql.SqlWith;
import org.apache.calcite.sql.SqlWithItem;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;

import java.util.ArrayList;
import java.util.List;

/**
 * Converts Pangrova AST nodes to Calcite SqlNode tree.
 * Expression conversion is delegated to {@link ExpressionToSqlNodeConverter}.
 * Supports: SELECT (with DISTINCT), JOIN, UNION ALL, IN, window functions,
 * subqueries, and custom Pangrova extensions.
 *
 * <p>Extension statement conversion is delegated to
 * {@link ExtensionStatementSqlNodeConverter}.</p>
 */
public final class AstToSqlNodeConverter {

    private static final SqlParserPos POS = SqlParserPos.ZERO;
    private final boolean snapshotSelectorsBound;
    private final boolean mergeInput;
    private final java.util.function.Consumer<org.pangrova.parser.api.ast.SystemTableReference> metadataRelation;

    public AstToSqlNodeConverter() {
        this(false, ignored -> { });
    }

    AstToSqlNodeConverter(boolean snapshotSelectorsBound,
            java.util.function.Consumer<org.pangrova.parser.api.ast.SystemTableReference> metadataRelation) {
        this(snapshotSelectorsBound, metadataRelation, false);
    }

    private AstToSqlNodeConverter(boolean snapshotSelectorsBound,
            java.util.function.Consumer<org.pangrova.parser.api.ast.SystemTableReference> metadataRelation,
            boolean mergeInput) {
        this.mergeInput = mergeInput;
        this.snapshotSelectorsBound = snapshotSelectorsBound;
        this.metadataRelation = java.util.Objects.requireNonNull(metadataRelation);
    }

    private final ExpressionToSqlNodeConverter exprConverter = new ExpressionToSqlNodeConverter(this);
    private final ExtensionStatementSqlNodeConverter extensionConverter =
            new ExtensionStatementSqlNodeConverter(this);

    /**
     * Converts an Pangrova AST statement to a Calcite SqlNode tree.
     *
     * @param stmt statement to convert
     * @return equivalent Calcite SqlNode
     */
    public SqlNode convert(Statement stmt) {
        if (stmt instanceof CteQuery cte) return convertCteQuery(cte);
        if (stmt instanceof SetQuery sq) return convertSetQuery(sq);
        if (stmt instanceof Query q) return convertQuery(q);
        if (stmt instanceof org.pangrova.parser.api.ast.statement.dml.MergeStatement) {
            // Carry the restriction into every nested source before conversion can erase TABLESAMPLE.
            return new AstToSqlNodeConverter(snapshotSelectorsBound, metadataRelation, true)
                    .extensionConverter.convert(stmt);
        }
        return extensionConverter.convert(stmt);
    }

    public SqlNode convertExpression(Expression expr) {
        return exprConverter.convert(expr);
    }

    // ── CTE query (WITH ... AS ...) ──

    private SqlNode convertCteQuery(CteQuery cte) {
        List<SqlNode> withItems = cte.ctes().stream().map(def -> {
            SqlIdentifier name = new SqlIdentifier(def.name(), POS);
            SqlNodeList columns = def.columnList().isEmpty() ? null
                    : new SqlNodeList(def.columnList().stream()
                            .map(column -> (SqlNode) new SqlIdentifier(column, POS)).toList(), POS);
            SqlNode query = convert(def.query());
            return (SqlNode) new SqlWithItem(POS, name, columns, query,
                    SqlLiteral.createBoolean(cte.recursive(), POS));
        }).toList();
        SqlNodeList withList = new SqlNodeList(withItems, POS);
        return new SqlWith(POS, withList, convert(cte.body()));
    }

    // ── Set query (UNION ALL / UNION / INTERSECT / EXCEPT) ──

    private SqlNode convertSetQuery(SetQuery sq) {
        List<Query> queries = sq.queries();
        List<SetOperatorType> operators = sq.operators();
        SqlNode result = convertQuery(queries.get(0));
        for (int i = 0; i < operators.size(); i++) {
            SetOperatorType op = operators.get(i);
            SqlNode right = convertQuery(queries.get(i + 1));
            // Consume the higher-precedence INTERSECT terms before UNION or EXCEPT.
            while (op != SetOperatorType.INTERSECT && i + 1 < operators.size()
                    && operators.get(i + 1) == SetOperatorType.INTERSECT) {
                i++;
                right = new SqlBasicCall(SqlStdOperatorTable.INTERSECT,
                        new SqlNode[]{right, convertQuery(queries.get(i + 1))}, POS);
            }
            result = new SqlBasicCall(mapSetOperator(op), new SqlNode[]{result, right}, POS);
        }
        if (sq.orderBy().isEmpty() && sq.offset().isEmpty() && sq.limit().isEmpty()) return result;
        var orderBy = sq.orderBy().isEmpty() ? SqlNodeList.EMPTY : convertOrderBy(sq.orderBy());
        return new SqlOrderBy(POS, result, orderBy, sq.offset().map(this::convertExpression).orElse(null),
                sq.limit().map(this::convertExpression).orElse(null));
    }

    private static SqlOperator mapSetOperator(SetOperatorType type) {
        return switch (type) {
            case UNION_ALL -> SqlStdOperatorTable.UNION_ALL;
            case UNION_DISTINCT -> SqlStdOperatorTable.UNION;
            case INTERSECT -> SqlStdOperatorTable.INTERSECT;
            case EXCEPT -> SqlStdOperatorTable.EXCEPT;
        };
    }

    // ── Query ──

    SqlNode convertQuery(Query query) {
        SqlNodeList keywords = query.distinct()
                ? new SqlNodeList(List.of(SqlSelectKeyword.DISTINCT.symbol(POS)), POS) : null;
        SqlNodeList selectList = convertSelectItems(query.selectItems());
        SqlNode from = convertFrom(query.from(), query.joins());
        SqlNode where = query.where().map(this::convertExpression).orElse(null);
        SqlNodeList groupBy = convertGroupBy(query.groupBy());
        SqlNode having = query.having().map(this::convertExpression).orElse(null);
        SqlNodeList windows = query.windowDefinitions().isEmpty() ? null
                : new SqlNodeList(query.windowDefinitions().stream()
                        .map(exprConverter::convertWindowDeclaration).toList(), POS);
        SqlNodeList orderBy = convertOrderBy(query.orderBy());
        SqlNode fetch = query.limit().map(this::convertExpression).orElse(null);
        SqlNode offset = query.offset().map(this::convertExpression).orElse(null);

        SqlNode qualify = query.qualify().map(this::convertExpression).orElse(null);
        return new SqlSelect(POS, keywords, selectList, from, where,
                groupBy, having, windows, qualify, orderBy, offset, fetch, null);
    }

    // ── Select items ──

    private SqlNodeList convertSelectItems(List<SelectItem> items) {
        return new SqlNodeList(items.stream().map(this::convertSelectItem).toList(), POS);
    }

    private SqlNode convertSelectItem(SelectItem item) {
        if (item instanceof AllColumns) return SqlIdentifier.star(POS);
        ExpressionItem ei = (ExpressionItem) item;
        SqlNode expr = convertExpression(ei.expression());
        if (ei.alias().isPresent()) {
            return SqlStdOperatorTable.AS.createCall(POS, expr, new SqlIdentifier(ei.alias().get(), POS));
        }
        return expr;
    }

    // ── FROM clause ──

    private SqlNode convertFrom(List<TableRef> tables, List<JoinClause> joins) {
        if (tables.isEmpty()) return null;
        SqlNode result = convertTableRef(tables.get(0));
        for (int i = 1; i < tables.size(); i++) {
            result = new SqlJoin(POS, result,
                    SqlLiteral.createBoolean(false, POS),
                    JoinType.COMMA.symbol(POS),
                    convertTableRef(tables.get(i)),
                    JoinConditionType.NONE.symbol(POS), null);
        }
        for (JoinClause join : joins) {
            result = convertJoinClause(result, join);
        }
        return result;
    }

    private SqlNode convertJoinClause(SqlNode left, JoinClause join) {
        JoinType calciteJoinType = mapJoinType(join.joinType());
        SqlNode right = convertTableRef(join.right());
        SqlNode condition = join.condition().map(this::convertExpression).orElse(null);
        if (join.temporalMatch().isPresent()) {
            var temporal = join.temporalMatch().orElseThrow();
            var alias = join.right().alias().orElseThrow(() ->
                    new IllegalArgumentException("ASOF requires an explicit observation alias"));
            var arguments = new ExplicitTemporalJoin.Arguments(
                    ExplicitTemporalJoin.observationColumn(temporal.observationSequence(), alias),
                    ExplicitTemporalJoin.observationColumn(temporal.observationId(), alias),
                    temporal.toleranceNs(), temporal.nearest(), temporal.resourceBudget());
            return new ExplicitTemporalJoin(POS, left, right, condition, convertExpression(temporal.matchTime()),
                    join.joinType() == SqlJoinType.LEFT, arguments);
        }
        JoinConditionType condType;
        if (condition != null) {
            condType = JoinConditionType.ON;
        } else if (!join.usingColumns().isEmpty()) {
            condType = JoinConditionType.USING;
            condition = new SqlNodeList(join.usingColumns().stream()
                    .map(column -> (SqlNode) new SqlIdentifier(column, POS)).toList(), POS);
        } else {
            condType = JoinConditionType.NONE;
        }
        return new SqlJoin(POS, left, SqlLiteral.createBoolean(false, POS),
                calciteJoinType.symbol(POS), right, condType.symbol(POS), condition);
    }

    private static JoinType mapJoinType(SqlJoinType jt) {
        return switch (jt) {
            case INNER -> JoinType.INNER;
            case LEFT -> JoinType.LEFT;
            case RIGHT -> JoinType.RIGHT;
            case FULL -> JoinType.FULL;
            case CROSS -> JoinType.CROSS;
            case COMMA -> JoinType.COMMA;
        };
    }

    SqlNode convertTableRef(TableRef ref) {
        if (mergeInput && ref.tableSample().isPresent()) {
            throw new PlannerException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "MERGE cannot use a TABLESAMPLE source without an exact sampling plan");
        }
        if (ref.isValues()) {
            var valuesTable = ref.valuesTable().orElseThrow();
            SqlNode[] rows = valuesTable.rows().stream()
                    .map(row -> SqlStdOperatorTable.ROW.createCall(POS,
                            row.stream().map(this::convertExpression).toArray(SqlNode[]::new)))
                    .toArray(SqlNode[]::new);
            SqlNode values = SqlStdOperatorTable.VALUES.createCall(POS, rows);
            if (ref.alias().isEmpty()) {
                return values;
            }
            List<SqlNode> operands = new ArrayList<>();
            operands.add(values);
            operands.add(new SqlIdentifier(ref.alias().orElseThrow(), POS));
            valuesTable.columnAliases().stream()
                    .map(name -> new SqlIdentifier(name, POS)).forEach(operands::add);
            return SqlStdOperatorTable.AS.createCall(POS, operands.toArray(SqlNode[]::new));
        }
        if (ref.isTableFunction()) {
            return convertLateralTableFunction(ref);
        }
        if (ref.isDerived()) {
            SqlNode subquery = convert(ref.subquery().orElseThrow());
            if (ref.lateral()) {
                subquery = SqlStdOperatorTable.LATERAL.createCall(POS, subquery);
            }
            return wrapAlias(subquery, ref.alias());
        }
        Identifier tableName = ref.systemTableRef().map(systemTable -> {
            var kind = org.pangrova.connector.api.enums.MetadataTableKind.fromSuffix(systemTable.systemTableName())
                    .orElseThrow(() -> new PlannerException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                            "System table has no Native reader: " + systemTable.systemTableName()));
            metadataRelation.accept(systemTable);
            List<String> parts = new ArrayList<>(systemTable.baseTable().parts());
            int last = parts.size() - 1;
            parts.set(last, parts.get(last) + "$" + kind.suffix());
            return new Identifier(parts);
        }).orElseGet(() -> {
            var parts = ref.name().parts();
            if (parts.get(parts.size() - 1).indexOf('$') >= 0) {
                throw new PlannerException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                        "Literal dollar-bearing SELECT relation is not supported");
            }
            return ref.name();
        });
        SqlNode node = applyTimeTravel(id(tableName), ref);
        // UNPIVOT: wrap table in SqlUnpivot
        if (ref.unpivotClause().isPresent()) {
            node = convertUnpivot(node, ref.unpivotClause().get());
        }
        // PIVOT: wrap table in SqlPivot
        if (ref.pivotClause().isPresent()) {
            node = convertPivot(node, ref.pivotClause().get());
        }
        return wrapAlias(node, ref.alias());
    }

    private SqlNode convertLateralTableFunction(TableRef ref) {
        var funcRef = ref.tableFunctionRef().orElseThrow();
        if (funcRef.functionType() == TableFunctionType.GENERATE_SERIES) {
            return convertGenerateSeries(funcRef, ref.lateral());
        }
        SqlNode argument = convertExpression(funcRef.argument());
        SqlNode unnest;
        if (funcRef.functionType() == TableFunctionType.POSEXPLODE
                || funcRef.functionType() == TableFunctionType.UNNEST_WITH_ORDINALITY) {
            // Keep the standard UNNEST layout through validation and relational lowering.
            unnest = new SqlUnnestOperator(true)
                    .createCall(POS, argument);
        } else {
            unnest = SqlStdOperatorTable.UNNEST.createCall(POS, argument);
        }
        if (funcRef.functionType() == TableFunctionType.POSEXPLODE) {
            return positionFirst(funcRef, unnest);
        }
        return aliasTableFunction(unnest, funcRef, funcRef.columnAliases());
    }

    private static SqlNode aliasTableFunction(SqlNode node, TableFunctionRef funcRef, List<String> columnAliases) {
        if (funcRef.alias().isEmpty()) {
            return node;
        }
        List<SqlNode> operands = new ArrayList<>();
        operands.add(node);
        operands.add(new SqlIdentifier(funcRef.alias().orElseThrow(), POS));
        for (String columnAlias : columnAliases) {
            operands.add(new SqlIdentifier(columnAlias, POS));
        }
        return SqlStdOperatorTable.AS.createCall(POS, operands.toArray(SqlNode[]::new));
    }

    /** POSEXPLODE exposes the position before the collection's expanded fields. */
    private static SqlNode positionFirst(TableFunctionRef funcRef, SqlNode unnest) {
        // Bind aliases against the standard element(s)-then-ordinality layout first.
        // This preserves Calcite's column count, types, and scalar table-alias behavior.
        var columns = new ArrayList<>(funcRef.columnAliases());
        String position = SqlUnnestOperator.ORDINALITY_COLUMN_NAME;
        if (!columns.isEmpty()) {
            position = columns.remove(0);
            columns.add(position);
        }
        SqlNode input = aliasTableFunction(unnest, funcRef, columns);
        var ordinal = new SqlIdentifier(position, POS);
        // Let Calcite derive the remaining fields: ARRAY, MAP and ROW may have different widths.
        var rest = new SqlStarExclude(POS, SqlIdentifier.star(POS),
                new SqlNodeList(List.of(new SqlIdentifier(position, POS)), POS));
        var projection = new SqlSelect(POS, null, new SqlNodeList(List.of(ordinal, rest), POS),
                input, null, null, null, null, null, null, null, null, null);
        return aliasTableFunction(SqlStdOperatorTable.LATERAL.createCall(POS, projection), funcRef, List.of());
    }

    private SqlNode convertGenerateSeries(TableFunctionRef funcRef, boolean lateral) {
        List<SqlNode> arguments = new ArrayList<>();
        arguments.add(convertExpression(funcRef.argument()));
        arguments.add(convertExpression(funcRef.endArgument().orElseThrow(
                () -> new IllegalArgumentException("GENERATE_SERIES requires start and stop"))));
        funcRef.stepArgument().ifPresent(step -> arguments.add(convertExpression(step)));
        SqlNode invocation = new SqlUnresolvedFunction(new SqlIdentifier("GENERATE_SERIES", POS),
                null, null, null, null, SqlFunctionCategory.USER_DEFINED_TABLE_FUNCTION)
                .createCall(POS, arguments.toArray(SqlNode[]::new));
        SqlNode table = SqlStdOperatorTable.COLLECTION_TABLE.createCall(POS, invocation);
        List<SqlNode> alias = new ArrayList<>();
        alias.add(lateral ? SqlStdOperatorTable.LATERAL.createCall(POS, table) : table);
        alias.add(new SqlIdentifier(funcRef.alias().orElse("generate_series"), POS));
        funcRef.columnAliases().stream().map(name -> new SqlIdentifier(name, POS))
                .forEach(alias::add);
        return SqlStdOperatorTable.AS.createCall(POS, alias.toArray(SqlNode[]::new));
    }

    private SqlNode applyTimeTravel(SqlNode table, TableRef ref) {
        if (snapshotSelectorsBound || ref.timeTravelSpec().isEmpty()) {
            return table;
        }
        TimeTravelSpec spec = ref.timeTravelSpec().get();
        SqlNode period = switch (spec.type()) {
            case BRANCH -> SqlLiteral.createCharString("branch:" + spec.refName(), POS);
            case TAG -> SqlLiteral.createCharString("tag:" + spec.refName(), POS);
            case SYSTEM_TIME, SYSTEM_VERSION -> convertExpression(spec.expression());
        };
        return new SqlSnapshot(POS, table, period);
    }

    private static SqlNode wrapAlias(SqlNode node, java.util.Optional<String> alias) {
        if (alias.isEmpty()) {
            return node;
        }
        return SqlStdOperatorTable.AS.createCall(POS, node, new SqlIdentifier(alias.get(), POS));
    }

    // ── GROUP BY / ORDER BY ──

    private SqlNodeList convertGroupBy(List<GroupByItem> groupBy) {
        if (groupBy.isEmpty()) return null;
        return new SqlNodeList(groupBy.stream().map(this::convertGroupByItem).toList(), POS);
    }

    private SqlNode convertGroupByItem(GroupByItem item) {
        if (item instanceof GroupByExpression gbe) {
            return convertExpression(gbe.expression());
        }
        if (item instanceof GroupingSets gs) {
            // Preserve explicit grouping membership. Cardinality alone cannot establish
            // that a collection is a ROLLUP prefix sequence or a CUBE power set.
            return SqlStdOperatorTable.GROUPING_SETS.createCall(POS,
                    gs.sets().stream().map(this::convertGroupingSet).toArray(SqlNode[]::new));
        }
        if (item instanceof CubeGroupBy cube) {
            return SqlStdOperatorTable.CUBE.createCall(
                    POS,
                    cube.columns().stream().map(this::convertExpression).toArray(SqlNode[]::new));
        }
        if (item instanceof RollupGroupBy rollup) {
            return SqlStdOperatorTable.ROLLUP.createCall(
                    POS,
                    rollup.columns().stream().map(this::convertExpression).toArray(SqlNode[]::new));
        }
        throw new IllegalArgumentException("Unknown GroupByItem type: " + item.getClass().getSimpleName());
    }

    /** Match Calcite's grouping syntax: empty set, scalar grouping key, or a ROW of multiple keys. */
    private SqlNode convertGroupingSet(List<Expression> set) {
        if (set.isEmpty()) {
            return new SqlNodeList(List.of(), POS);
        }
        if (set.size() == 1) {
            return convertExpression(set.get(0));
        }
        return SqlStdOperatorTable.ROW.createCall(POS,
                set.stream().map(this::convertExpression).toArray(SqlNode[]::new));
    }

    SqlNodeList convertOrderBy(List<SortItem> orderBy) {
        if (orderBy.isEmpty()) return null;
        return new SqlNodeList(orderBy.stream().map(this::convertSortItem).toList(), POS);
    }

    private SqlNode convertSortItem(SortItem item) {
        SqlNode expr = convertExpression(item.expression());
        if (item.direction().isPresent() && item.direction().get() == SortDirection.DESC) {
            expr = SqlStdOperatorTable.DESC.createCall(POS, expr);
        }
        if (item.nullOrdering().isPresent()) {
            if (item.nullOrdering().get() == NullOrdering.FIRST) {
                expr = SqlStdOperatorTable.NULLS_FIRST.createCall(POS, expr);
            } else {
                expr = SqlStdOperatorTable.NULLS_LAST.createCall(POS, expr);
            }
        }
        return expr;
    }

    // ── Helpers ──

    private SqlNode id(Identifier ident) { return new SqlIdentifier(ident.parts(), POS); }

    // ── UNPIVOT / PIVOT ──

    private SqlNode convertUnpivot(SqlNode source, UnpivotClause unpivot) {
        boolean includeNulls = unpivot.nullHandling() == UnpivotNullHandling.INCLUDE;
        // measureList: the value column(s)
        SqlNodeList measureList = new SqlNodeList(
                List.of(new SqlIdentifier(unpivot.valueColumn().parts(), POS)), POS);
        // axisList: the FOR column(s)
        SqlNodeList axisList = new SqlNodeList(
                List.of(new SqlIdentifier(unpivot.nameColumn().parts(), POS)), POS);
        // A source tuple and its optional axis-value tuple are distinct operands.
        List<SqlNode> inItems = unpivot.sourceColumns().stream().map(col -> {
            SqlNodeList sourceColumns = new SqlNodeList(
                    List.of(new SqlIdentifier(col.column().parts(), POS)), POS);
            if (col.alias().isPresent()) {
                SqlNodeList axisValues = new SqlNodeList(
                        List.of(SqlLiteral.createCharString(col.alias().get(), POS)), POS);
                return (SqlNode) SqlStdOperatorTable.AS.createCall(POS, sourceColumns, axisValues);
            }
            return (SqlNode) sourceColumns;
        }).toList();
        SqlNodeList inList = new SqlNodeList(inItems, POS);
        return new SqlUnpivot(POS, source, includeNulls, measureList, axisList, inList);
    }

    private SqlNode convertPivot(SqlNode source, PivotClause pivot) {
        // aggList: aggregate function calls
        List<SqlNode> aggItems = pivot.aggregates().stream().map(agg -> {
            SqlNode arg = convertExpression(agg.argument());
            SqlNode call = new SqlBasicCall(
                    new SqlUnresolvedFunction(new SqlIdentifier(agg.function().parts(), POS),
                            null, null, null, null, SqlFunctionCategory.USER_DEFINED_FUNCTION),
                    new SqlNode[]{arg}, POS);
            if (agg.alias().isPresent()) {
                return (SqlNode) SqlStdOperatorTable.AS.createCall(POS, call,
                        new SqlIdentifier(agg.alias().get(), POS));
            }
            return call;
        }).toList();
        SqlNodeList aggList = new SqlNodeList(aggItems, POS);
        // axisList: FOR column
        SqlNodeList axisList = new SqlNodeList(
                List.of(new SqlIdentifier(pivot.forColumn().parts(), POS)), POS);
        // Match the Calcite axis-value tuple contract even for one pivot key.
        List<SqlNode> inItems = pivot.inValues().stream().map(pv -> {
            SqlNodeList axisValues = new SqlNodeList(List.of(convertExpression(pv.value())), POS);
            if (pv.alias().isPresent()) {
                return (SqlNode) SqlStdOperatorTable.AS.createCall(POS, axisValues,
                        new SqlIdentifier(pv.alias().get(), POS));
            }
            return (SqlNode) axisValues;
        }).toList();
        SqlNodeList inList = new SqlNodeList(inItems, POS);
        return new SqlPivot(POS, source, aggList, axisList, inList);
    }
}
