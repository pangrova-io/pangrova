package org.pangrova.connector.lance;

import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;

import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.table.RetainedLogicalRowIdentity;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Ordered logical declarations shared by V0 DDL and future exact published schema intents. */
final class LanceSchemaEvolutionPlan {
    static final List<String> STRUCTURAL_COLUMN_PROPERTIES = List.of(
            "pangrova.vector.dimension.", "pangrova.array.element.",
            FileColumnDeclaration.COLUMN_PREFIX, FileColumnDeclaration.STORAGE_PREFIX);

    private LanceSchemaEvolutionPlan() {}

    record Declaration(List<LanceColumn> columns, Map<String, String> properties) {
        Declaration {
            columns = List.copyOf(columns);
            properties = Map.copyOf(properties);
            LanceFileDeclaration.requireExact(columns, properties);
        }
    }

    static void requireUserColumnName(String name) {
        if (name == null || name.isBlank() || RetainedLogicalRowIdentity.FIELD_NAME.equalsIgnoreCase(name)) {
            throw new IllegalArgumentException("Lance column name is empty or reserved");
        }
    }

    static Declaration rename(LanceTableHandle current, String from, String to) {
        requireUserColumnName(to);
        if (current.columns().stream().noneMatch(value -> value.name().equals(from))
                || current.columns().stream().anyMatch(value -> value.name().equals(to))) {
            throw new IllegalArgumentException("Lance RENAME requires an existing source and unused destination");
        }
        var columns = current.columns().stream().map(value -> value.name().equals(from)
                ? new LanceColumn(to, value.type(), value.signature()) : value).toList();
        var properties = new LinkedHashMap<>(current.properties());
        for (String prefix : STRUCTURAL_COLUMN_PROPERTIES) {
            String value = properties.remove(prefix + from);
            if (value != null && properties.putIfAbsent(prefix + to, value) != null) {
                throw new IllegalArgumentException("Lance RENAME destination has stale structural properties");
            }
        }
        return new Declaration(columns, properties);
    }

    static Declaration drop(LanceTableHandle current, String column) {
        requireUserColumnName(column);
        var columns = current.columns().stream().filter(value -> !value.name().equals(column)).toList();
        if (columns.size() == current.columns().size()
                || columns.stream().noneMatch(value ->
                        !RetainedLogicalRowIdentity.FIELD_NAME.equalsIgnoreCase(value.name()))) {
            throw new IllegalArgumentException("Lance DROP requires an existing non-final user column");
        }
        var properties = new LinkedHashMap<>(current.properties());
        STRUCTURAL_COLUMN_PROPERTIES.forEach(prefix -> properties.remove(prefix + column));
        return new Declaration(columns, properties);
    }

    /**
     * Builds the exact logical target from a catalog-owned accepted base, not an arbitrary target payload.
     * The proposed physical fingerprint and retained field ID must later be verified by the qualified Native producer.
     */
    static SourceSchemaEvolutionIntent renameIntent(String executionId, LanceCatalogStore.Snapshot accepted,
            SourceSchemaEvolutionIntent.RenameColumn change, byte[] proposedSchemaFence) {
        return intent(executionId, accepted, change, proposedSchemaFence,
                rename(accepted.table(), change.sourceName(), change.targetName()));
    }

    static SourceSchemaEvolutionIntent dropIntent(String executionId, LanceCatalogStore.Snapshot accepted,
            SourceSchemaEvolutionIntent.DropColumn change, byte[] proposedSchemaFence) {
        return intent(executionId, accepted, change, proposedSchemaFence,
                drop(accepted.table(), change.sourceName()));
    }

    private static SourceSchemaEvolutionIntent intent(String executionId, LanceCatalogStore.Snapshot accepted,
            SourceSchemaEvolutionIntent.Change change, byte[] proposedSchemaFence, Declaration declaration) {
        var base = accepted.table();
        var target = new LanceTableHandle(base.catalog(), base.tenantId(), base.table(), base.tableId(),
                base.datasetUri(), declaration.columns(), declaration.properties(), proposedSchemaFence,
                Math.addExact(base.version(), 1), Math.addExact(base.revision(), 1), base.rowCount());
        return new SourceSchemaEvolutionIntent(executionId,
                new SourceSnapshot(LanceCatalogStore.state(base), accepted.reference()),
                LanceCatalogStore.state(target), change);
    }
}
