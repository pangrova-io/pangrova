package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.parser.api.ast.AllColumns;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.TableRef;
import org.pangrova.parser.api.ast.expression.BinaryExpression;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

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
        var fields = new HashMap<String, IcebergInputReader.Column>();
        var ids = new HashSet<Integer>();
        for (var field : authorized) {
            if (field.id() <= 0 || !ids.add(field.id()) || fields.put(field.name(), field) != null) throw denied();
        }
        var names = new LinkedHashSet<String>();
        for (var column : schema) {
            var field = fields.get(column.name());
            if (field == null || !names.add(column.name())
                    || field.id() != column.fieldId().orElseThrow(MetaMaterializationProjection::denied)) {
                throw denied();
            }
        }
        if (query.selectItems().size() != 1 || !(query.selectItems().get(0) instanceof AllColumns)) {
            names.clear();
            for (var item : query.selectItems()) {
                if (!(item instanceof ExpressionItem expression) || expression.alias().isPresent()
                        || !(expression.expression() instanceof Identifier id)
                        || !names.add(columnName(id, relation, fields))) {
                    throw unavailable();
                }
            }
        }
        if (names.isEmpty()) throw denied();
        for (var name : names) requireReadable(name, fields);
        // A predicate can reveal the value of a column even if it is never returned.
        query.where().ifPresent(predicate -> requirePredicate(predicate, relation, fields, 0));
        return List.copyOf(names);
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
}
