package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.parser.api.ast.AllColumns;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.TableRef;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;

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
                        || !(expression.expression() instanceof Identifier id) || id.parts().size() != 1
                        || !names.add(id.parts().get(0))) {
                    throw unavailable();
                }
            }
        }
        if (names.isEmpty()) throw denied();
        for (var name : names) {
            var field = fields.get(name);
            if (field == null || !field.readable() || field.requiresMask()) throw denied();
        }
        return List.copyOf(names);
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Materialization requires exact authorized source fields");
    }
}
