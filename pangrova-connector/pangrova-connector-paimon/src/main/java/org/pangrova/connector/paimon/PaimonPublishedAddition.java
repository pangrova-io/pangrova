package org.pangrova.connector.paimon;

import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataTypes;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.v2.ColumnMapping;
import org.pangrova.protocol.v2.SchemaEvolution;

import java.util.HashMap;
import java.util.Map;

/** A single nullable BIGINT at the tail of the same SDK fixed-key table, with all old IDs preserved. */
final class PaimonPublishedAddition {
    private PaimonPublishedAddition() {}

    static TableSchema declared(PaimonServingCatalog.Selected selected) {
        var root = selected.targetRoot();
        var before = TableSchema.fromJson(selected.seed().json());
        var next = TableSchema.fromJson(selected.pendingAddition().orElseThrow().json());
        PaimonCatalogAppendSession.requireSchema(before, selected.publication().root());
        PaimonCatalogAppendSession.requireSchema(next, root);
        require(root.scope().tableRoot(), before, next);
        return next;
    }

    static void require(String location, TableSchema before, TableSchema next) {
        var n = before.fields().size();
        if (!location.startsWith("s3://") || before.id() != 0 || next.id() != 1 || n == 0
                || !PaimonFixedPrimaryKeyWriteEffect.supportsInsert(before)
                || !PaimonFixedPrimaryKeyWriteEffect.supportsInsert(next)
                || !options(location, before).equals(options(location, next))
                || !before.primaryKeys().equals(next.primaryKeys())
                || !before.partitionKeys().equals(next.partitionKeys())
                || next.fields().size() != n + 1 || !before.fields().equals(next.fields().subList(0, n))
                || !next.fields().get(n).type().equals(DataTypes.BIGINT())
                || next.fields().get(n).id() != before.highestFieldId() + 1
                || next.fields().get(n).id() != next.highestFieldId()
                || next.options().containsKey("fields." + next.fields().get(n).name() + ".default-value")) {
            throw new IllegalArgumentException("Paimon schema is not the original fixed-key BIGINT addition");
        }
        for (int i = 0; i <= n; i++) {
            if (next.fields().get(i).id() != i) {
                throw new IllegalArgumentException("Paimon schema addition requires unmodified original field IDs");
            }
        }
    }

    private static Map<String, String> options(String location, TableSchema schema) {
        var options = new HashMap<>(schema.options());
        var path = options.remove("path");
        if (path != null && !new Path(location).equals(new Path(path))) {
            throw new IllegalArgumentException("Paimon schema belongs to another table root");
        }
        return options;
    }

    static SchemaEvolution projection(TableSchema next) {
        var result = SchemaEvolution.newBuilder();
        for (var field : next.fields()) {
            result.addColumnMappings(ColumnMapping.newBuilder().setTargetFieldId(field.id())
                    .setSourceFieldId(field.id() == next.highestFieldId() ? -1 : field.id())
                    .setTargetName(field.name()).setSourceName(field.name()));
        }
        return result.build();
    }
}
