package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.metastore.client.MaterializationIntervalClient.Request;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Name;
import org.pangrova.parser.api.ast.AllColumns;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.SetQuery;
import org.pangrova.parser.api.ast.TableRef;
import org.pangrova.parser.api.ast.expression.BinaryExpression;
import org.pangrova.parser.api.ast.expression.CastExpression;
import org.pangrova.parser.api.ast.expression.IsNullExpression;
import org.pangrova.parser.api.ast.type.DataTypeSpec;
import org.pangrova.parser.api.enums.BaseType;
import org.pangrova.parser.api.enums.BinaryExpressionOperator;
import org.pangrova.protocol.catalog.MaterializationGroupedMembership;
import org.pangrova.protocol.catalog.MaterializationGroupedMembership.Field;
import org.pangrova.protocol.catalog.MaterializationGroupedMembership.Scalar;
import org.pangrova.types.enums.PangrovaType;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;

/**
 * Canonical SQL for a keyed/CDC interval: the previous generation without the
 * signed affected groups plus the grouped definition restricted to exactly
 * those groups. The two predicates are syntactic complements in negation
 * normal form over the directly exposed grouping keys, matching
 * {@code MaterializationAffectedKeyPredicate}.
 *
 * <p>The real planner lowers this query to a base Filter->Read and a target
 * Project/Aggregate/Filter->Read shape accepted by the grouped interval task
 * contract. The Worker independently verifies the two predicates and original
 * endpoint membership before writing the candidate generation.</p>
 */
final class MetaMaterializationKeyedQuery {
    private static final String TARGET_ALIAS = "__pangrova_keyed_target";
    private MetaMaterializationKeyedQuery() {}

    /** Source IDs belong to the original table. The physical base has its own
     * IDs, but its ordered output must match the definition without a UNION cast. */
    static SetQuery prepare(Request request, Query query, MetaMaterializationProjection.Grouped projection,
            List<Column> source, List<Column> base, MaterializationGroupedMembership held) {
        var name = request.source().name();
        if (held == null || !held.equals(request.grouped()) || request.name().equals(name)
                || query.from().size() != 1 || query.from().get(0).name() == null
                || !query.from().get(0).name().parts().equals(List.of(name.catalog(), name.schema(), name.table()))
                || query.where().isPresent()
                || !projection.grouping().equals(MetaMaterializationIntervalRead.groupingColumns(query))
                || base.size() != projection.columns().size()) throw denied();
        for (int index = 0; index < base.size(); index++) {
            var expected = projection.columns().get(index);
            var actual = base.get(index);
            if (!expected.name().equals(actual.name()) || expected.type() != actual.type()) throw denied();
        }
        for (var field : held.fields()) {
            var type = switch (field.scalar()) {
                case BOOLEAN -> PangrovaType.BOOLEAN;
                case INTEGER -> PangrovaType.INTEGER;
                case LONG -> PangrovaType.BIGINT;
                case STRING -> PangrovaType.VARCHAR;
                case DATE -> PangrovaType.DATE;
            };
            if (source.stream().noneMatch(column -> column.fieldId().orElse(-1) == field.id()
                    && column.name().equals(field.name()) && column.type() == type)) throw denied();
        }
        return refresh(request.mode(), query, request.name(), held);
    }

    static SetQuery refresh(ChangeSetMode mode, Query query, Name base, MaterializationGroupedMembership grouped) {
        if (mode != ChangeSetMode.AFFECTED_KEY && mode != ChangeSetMode.CDC) throw denied();
        if (query == null || base == null || grouped == null
                || grouped.fields().isEmpty() || grouped.fields().size() > 16
                || grouped.keys().size() > 16_384) throw denied();
        if (query.from().size() != 1 || query.from().get(0).name() == null
                || !query.from().get(0).equals(new TableRef(query.from().get(0).name()))
                || query.from().get(0).name().parts().size() != 3
                || query.distinct() || !query.joins().isEmpty() || query.having().isPresent()
                || query.qualify().isPresent() || !query.windowDefinitions().isEmpty()
                || !query.orderBy().isEmpty() || query.rerankBy().isPresent()
                || query.limit().isPresent() || query.offset().isPresent()) throw denied();
        var grouping = MetaMaterializationIntervalRead.groupingColumns(query);
        var names = grouped.fields().stream().map(Field::name).toList();
        if (grouping.isEmpty() || names.size() != grouping.size()
                || new HashSet<>(names).size() != names.size()
                || !new HashSet<>(names).equals(new HashSet<>(grouping))) throw denied();
        var projected = new HashSet<String>();
        for (var item : query.selectItems()) {
            if (!(item instanceof ExpressionItem expression) || expression.alias().isPresent()
                    || !(expression.expression() instanceof Identifier identifier)
                    || identifier.parts().isEmpty()) continue;
            var parts = identifier.parts();
            var name = parts.get(parts.size() - 1);
            if (!names.contains(name) || !projected.add(name)) throw denied();
        }
        if (!projected.equals(new HashSet<>(names))) throw denied();
        var target = groupedCondition(grouped, true);
        var baseCondition = groupedCondition(grouped, false);
        var baseQuery = new Query(false, List.of(new AllColumns()),
                List.of(new TableRef(new Identifier(List.of(base.catalog(), base.schema(), base.table())))),
                List.of(), Optional.of(baseCondition), List.of(), Optional.empty(), Optional.empty(), List.of(),
                List.of(), Optional.empty(), Optional.empty(), Optional.empty());
        var targetQuery = new Query(false, List.of(new AllColumns()),
                List.of(TableRef.derived(query, Optional.of(TARGET_ALIAS))), List.of(),
                Optional.of(target), List.of(), Optional.empty(), Optional.empty(), List.of(),
                List.of(), Optional.empty(), Optional.empty(), Optional.empty());
        return new SetQuery(List.of(baseQuery, targetQuery));
    }

    /** Exact membership predicate or its total negation over the signed tuples. */
    private static Expression groupedCondition(MaterializationGroupedMembership grouped, boolean target) {
        if (grouped.keys().isEmpty()) {
            // Preserve both original scans. A constant filter would erase the
            // target scan, taking its independent file and owner proof with it.
            // IS NULL and IS NOT NULL always differ, including for null keys.
            var key = new Identifier(List.of(grouped.fields().get(0).name()));
            var bool = DataTypeSpec.PrimitiveType.of(BaseType.BOOLEAN);
            return compare(new CastExpression(new IsNullExpression(key, false), bool),
                    target ? BinaryExpressionOperator.EQUAL : BinaryExpressionOperator.NOT_EQUAL,
                    new CastExpression(new IsNullExpression(key, true), bool));
        }
        var keys = new ArrayList<Expression>();
        for (var key : grouped.keys()) {
            if (key.size() != grouped.fields().size()) throw denied();
            var fields = new ArrayList<Expression>();
            for (int index = 0; index < key.size(); index++) {
                var field = grouped.fields().get(index);
                var column = new Identifier(List.of(field.name()));
                var value = key.get(index);
                if (target) {
                    if (value == null) {
                        fields.add(new IsNullExpression(column, false));
                    } else {
                        fields.add(any(List.of(new IsNullExpression(column, true),
                                compare(column, BinaryExpressionOperator.EQUAL, literal(field.scalar(), value))),
                                BinaryExpressionOperator.AND));
                    }
                } else if (value == null) {
                    fields.add(new IsNullExpression(column, true));
                } else {
                    fields.add(any(List.of(new IsNullExpression(column, false),
                            compare(column, BinaryExpressionOperator.NOT_EQUAL, literal(field.scalar(), value))),
                            BinaryExpressionOperator.OR));
                }
            }
            keys.add(any(fields, target ? BinaryExpressionOperator.AND : BinaryExpressionOperator.OR));
        }
        return any(keys, target ? BinaryExpressionOperator.OR : BinaryExpressionOperator.AND);
    }

    private static Expression compare(Expression left, BinaryExpressionOperator operator, Expression right) {
        return new BinaryExpression(left, operator, right);
    }

    private static Expression any(List<Expression> values, BinaryExpressionOperator operator) {
        if (values.isEmpty()) throw denied();
        var result = values.get(0);
        for (int index = 1; index < values.size(); index++) {
            result = new BinaryExpression(result, operator, values.get(index));
        }
        return result;
    }

    private static Expression literal(Scalar scalar, String value) {
        try {
            return switch (scalar) {
                case BOOLEAN -> {
                    if (!"true".equals(value) && !"false".equals(value)) throw denied();
                    yield Literal.ofBoolean(Boolean.parseBoolean(value));
                }
                case INTEGER -> new CastExpression(Literal.ofString(value),
                        DataTypeSpec.PrimitiveType.of(BaseType.INTEGER));
                case LONG -> new CastExpression(Literal.ofString(value),
                        DataTypeSpec.PrimitiveType.of(BaseType.BIGINT));
                case STRING -> Literal.ofString(value);
                case DATE -> Literal.ofDate(value);
            };
        } catch (RuntimeException invalid) {
            throw denied();
        }
    }

    private static SecurityException denied() {
        return new SecurityException("Keyed materialization query requires exact grouping membership and output");
    }
}
