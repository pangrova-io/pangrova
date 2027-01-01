package org.pangrova.server.coordinator.bootstrap;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.parser.api.ast.AllColumns;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.TableRef;
import org.pangrova.parser.api.ast.expression.BinaryExpression;
import org.pangrova.parser.api.ast.expression.CastExpression;
import org.pangrova.parser.api.ast.expression.FunctionCall;
import org.pangrova.parser.api.ast.expression.StarFunctionCall;
import org.pangrova.parser.api.ast.expression.UnaryMinusExpression;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.metadata.catalog.MetadataResolvedTable;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.pangrova.server.coordinator.bootstrap.MetaMaterializations.unavailable;

/** Resolve a single signed field roster in SQL order, without carrying grants across statements. */
final class MetaMaterializationProjection {
    private MetaMaterializationProjection() {}

    /** Persist the declaration's resolved input. Refresh sessions never provide its defaults. */
    static Query bind(Query query, String catalog, String schema) {
        if (query.from().size() != 1) throw unavailable();
        var source = query.from().get(0);
        if (source.name() == null || !source.equals(new TableRef(source.name()))) throw unavailable();
        var selected = QualifiedTableName.resolve(source.name().parts(), catalog, schema);
        var bound = new TableRef(Identifier.of(selected.catalog(), selected.schema(), selected.table()));
        return new Query(query.distinct(), query.selectItems(), List.of(bound), query.joins(), query.where(),
                query.groupBy(), query.having(), query.qualify(), query.windowDefinitions(), query.orderBy(),
                query.rerankBy(), query.limit(), query.offset());
    }

    static List<String> select(Query query, List<Column> schema, List<IcebergInputReader.Column> authorized) {
        if (schema.isEmpty() || schema.size() != authorized.size()) throw denied();
        if (query.from().size() != 1 || query.from().get(0).name() == null) throw unavailable();
        var relation = query.from().get(0).name().parts();
        var fields = fields(schema, authorized);
        var names = new LinkedHashSet<String>();
        if (query.selectItems().size() != 1 || !(query.selectItems().get(0) instanceof AllColumns)) {
            for (var item : query.selectItems()) {
                if (!(item instanceof ExpressionItem expression) || expression.alias().isPresent()
                        || !(expression.expression() instanceof Identifier id)
                        || !names.add(columnName(id, relation, fields))) {
                    throw unavailable();
                }
            }
        } else {
            names.addAll(schema.stream().map(Column::name).toList());
        }
        if (names.isEmpty()) throw denied();
        for (var name : names) requireReadable(name, fields);
        // A predicate can reveal the value of a column even if it is never returned.
        query.where().ifPresent(predicate -> requirePredicate(predicate, relation, fields, 0));
        return List.copyOf(names);
    }

    /**
     * A single-source grouping aggregate definition whose directly exposed group
     * keys keep their source names. The real planner derives the output schema;
     * group keys must remain unaliased so the signed grouped membership can name
     * the same output columns in both interval predicates.
     */
    record Grouped(List<String> grouping, List<String> output, List<String> types) {
        Grouped {
            grouping = List.copyOf(grouping);
            output = List.copyOf(output);
            types = List.copyOf(types);
            if (grouping.isEmpty() || grouping.size() > 16 || output.isEmpty()
                    || output.size() != types.size()) throw denied();
        }
    }

    /** A query with a grouping clause or a derived select expression is validated as a grouped definition. */
    static boolean groupedShape(Query query) {
        if (!query.groupBy().isEmpty()) return true;
        for (var item : query.selectItems()) {
            if (!(item instanceof AllColumns)
                    && !(item instanceof ExpressionItem expression && expression.alias().isEmpty()
                    && expression.expression() instanceof Identifier)) return true;
        }
        return false;
    }

    static Grouped grouped(Query query, List<Column> schema, List<IcebergInputReader.Column> authorized) {
        if (query == null) throw unavailableGrouped();
        if (schema.isEmpty() || schema.size() != authorized.size()) throw denied();
        if (query.from().size() != 1 || query.from().get(0).name() == null) throw unavailableGrouped();
        var source = query.from().get(0);
        if (!source.equals(new TableRef(source.name())) || source.name().parts().size() != 3) throw unavailableGrouped();
        if (query.distinct() || !query.joins().isEmpty() || query.having().isPresent()
                || query.qualify().isPresent() || !query.windowDefinitions().isEmpty()
                || !query.orderBy().isEmpty() || query.rerankBy().isPresent()
                || query.limit().isPresent() || query.offset().isPresent()) throw unavailableGrouped();
        var relation = source.name().parts();
        var fields = fields(schema, authorized);
        var grouping = MetaMaterializationIntervalRead.groupingColumns(query);
        if (grouping.isEmpty()) throw unavailableGrouped();
        var output = new ArrayList<String>();
        var groupOutputs = new HashSet<String>();
        for (var item : query.selectItems()) {
            if (!(item instanceof ExpressionItem expression)) throw unavailableGrouped();
            var value = expression.expression();
            if (value instanceof Identifier id) {
                if (expression.alias().isPresent()) throw unavailableGrouped();
                var name = columnName(id, relation, fields);
                if (!grouping.contains(name) || !groupOutputs.add(name) || !output.add(name)) {
                    throw unavailableGrouped();
                }
                requireReadable(name, fields);
            } else if (value instanceof FunctionCall || value instanceof StarFunctionCall) {
                var alias = expression.alias().orElseThrow(MetaMaterializationProjection::unavailableGrouped);
                if (alias.isBlank() || alias.indexOf('\0') >= 0 || !output.add(alias)) {
                    throw unavailableGrouped();
                }
                requireAggregate(value, relation, fields, 0);
            } else {
                throw unavailableGrouped();
            }
        }
        if (groupOutputs.size() != grouping.size() || !groupOutputs.containsAll(grouping)
                || output.size() != new LinkedHashSet<>(output).size()) throw unavailableGrouped();
        query.where().ifPresent(predicate -> requirePredicate(predicate, relation, fields, 0));
        var planned = plan(query, relation, schema);
        if (!planned.isPartitionLocalAggregate() || !planned.isResultCacheSafe()
                || !planned.physicalToLogicalDynamicTables().isEmpty()
                || planned.splitSources().size() != 1) throw unavailableGrouped();
        var outputNames = planned.queryOutputColumns();
        var outputTypes = planned.queryOutputColumnTypeNames();
        if (outputNames.size() != output.size() || outputTypes.size() != output.size()
                || !outputNames.equals(output)) throw denied();
        return new Grouped(grouping, outputNames, outputTypes);
    }

    private static PlannedQuery plan(Query query, List<String> relation, List<Column> schema) {
        var metadata = new ConnectorTableMetadata(
                new SchemaTableName(relation.get(1), relation.get(2)),
                schema.stream().map(Column::name).toList(), schema, Map.of());
        var root = CalciteSchema.createRootSchema(false);
        var table = root.add(relation.get(0), new AbstractSchema())
                .add(relation.get(1), new AbstractSchema());
        table.add(relation.get(2), new MetadataResolvedTable(metadata));
        try {
            return new PangrovaPlanner(root, List.of(relation.get(0), relation.get(1)))
                    .planDefinition(new AstPrinter().print(query)).toPlannedQuery();
        } catch (RuntimeException invalid) {
            throw unavailableGrouped();
        }
    }

    private static void requireAggregate(Expression expression, List<String> relation,
            Map<String, IcebergInputReader.Column> fields, int depth) {
        if (depth > 8) throw unavailableGrouped();
        if (expression instanceof StarFunctionCall star) {
            if (star.window().isPresent() || star.filter().isPresent()
                    || star.name().parts().size() != 1
                    || !"COUNT".equalsIgnoreCase(star.name().parts().get(0))) throw unavailableGrouped();
            return;
        }
        if (!(expression instanceof FunctionCall call) || call.distinct()
                || call.filter().isPresent() || call.name().parts().size() != 1
                || !Set.of("COUNT", "SUM", "MIN", "MAX", "AVG")
                        .contains(call.name().parts().get(0).toUpperCase(Locale.ROOT))
                || call.arguments().isEmpty()) throw unavailableGrouped();
        for (var argument : call.arguments()) {
            requireAggregateArgument(argument, relation, fields, depth + 1);
        }
    }

    private static void requireAggregateArgument(Expression expression, List<String> relation,
            Map<String, IcebergInputReader.Column> fields, int depth) {
        if (depth > 8) throw unavailableGrouped();
        if (expression instanceof Identifier id) {
            requireReadable(columnName(id, relation, fields), fields);
            return;
        }
        if (expression instanceof Literal) return;
        if (expression instanceof BinaryExpression binary) {
            requireAggregateArgument(binary.left(), relation, fields, depth + 1);
            requireAggregateArgument(binary.right(), relation, fields, depth + 1);
            return;
        }
        if (expression instanceof UnaryMinusExpression unary) {
            requireAggregateArgument(unary.operand(), relation, fields, depth + 1);
            return;
        }
        if (expression instanceof CastExpression cast) {
            requireAggregateArgument(cast.operand(), relation, fields, depth + 1);
            return;
        }
        if (expression instanceof FunctionCall call && !call.distinct() && call.filter().isEmpty()) {
            for (var argument : call.arguments()) {
                requireAggregateArgument(argument, relation, fields, depth + 1);
            }
            return;
        }
        throw unavailableGrouped();
    }

    private static Map<String, IcebergInputReader.Column> fields(List<Column> schema,
            List<IcebergInputReader.Column> authorized) {
        var fields = new HashMap<String, IcebergInputReader.Column>();
        var ids = new HashSet<Integer>();
        for (var field : authorized) {
            if (field.id() <= 0 || !ids.add(field.id()) || fields.put(field.name(), field) != null) throw denied();
        }
        var names = new HashSet<String>();
        for (var column : schema) {
            var field = fields.get(column.name());
            if (field == null || !names.add(column.name())
                    || field.id() != column.fieldId().orElseThrow(MetaMaterializationProjection::denied)) {
                throw denied();
            }
        }
        return fields;
    }

    /** Only bounded comparisons to scalar literals; the original AST executes on the frozen input. */
    private static void requirePredicate(Expression expression, List<String> relation,
            Map<String, IcebergInputReader.Column> fields, int depth) {
        if (depth >= 8 || !(expression instanceof BinaryExpression binary)) throw unavailable();
        switch (binary.operator()) {
            case AND, OR -> {
                requirePredicate(binary.left(), relation, fields, depth + 1);
                requirePredicate(binary.right(), relation, fields, depth + 1);
            }
            case EQUAL, NOT_EQUAL, LESS_THAN, GREATER_THAN, LESS_THAN_OR_EQUAL, GREATER_THAN_OR_EQUAL -> {
                if (binary.left() instanceof Identifier id && binary.right() instanceof Literal literal) {
                    requireComparison(id, literal, relation, fields);
                } else if (binary.right() instanceof Identifier id && binary.left() instanceof Literal literal) {
                    requireComparison(id, literal, relation, fields);
                } else {
                    throw unavailable();
                }
            }
            default -> throw unavailable();
        }
    }

    private static void requireComparison(Identifier id, Literal literal, List<String> relation,
            Map<String, IcebergInputReader.Column> fields) {
        switch (literal.literalType()) {
            case INTEGER, DECIMAL, STRING, BOOLEAN -> requireReadable(columnName(id, relation, fields), fields);
            default -> throw unavailable();
        }
    }

    /** A qualifier must bind the actual FROM relation, not another table or a nested field. */
    private static String columnName(Identifier id, List<String> relation,
            Map<String, IcebergInputReader.Column> fields) {
        var parts = id.parts();
        int qualifier = parts.size() - 1;
        if (qualifier < 0 || qualifier > relation.size()) throw unavailable();
        if (qualifier == 0) return parts.get(0);
        var actual = relation.subList(relation.size() - qualifier, relation.size());
        if (fields.containsKey(parts.get(0)) || !actual.equals(parts.subList(0, qualifier))) throw unavailable();
        return parts.get(qualifier);
    }

    private static void requireReadable(String name, Map<String, IcebergInputReader.Column> fields) {
        var field = fields.get(name);
        if (field == null || !field.readable() || field.requiresMask()) throw denied();
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Materialization requires exact authorized source fields");
    }

    private static org.pangrova.common.exception.PangrovaException unavailableGrouped() {
        return new org.pangrova.common.exception.PangrovaException(
                org.pangrova.common.enums.PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE,
                "Grouped materialization definition requires directly exposed source grouping keys and bounded aggregates");
    }
}
