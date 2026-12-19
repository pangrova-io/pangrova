package org.pangrova.planner.analysis;

import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;

import java.util.List;
import java.util.Optional;

/**
 * Calcite-free descriptor of a table scan extracted from a query plan.
 *
 * <p>Used by SplitFetcher and IndexAwareSplitFetcher to enumerate connector
 * splits without requiring Calcite types in the coordinator module. All Calcite
 * tree-walking and predicate extraction is encapsulated in
 * {@link PlanSplitSourceExtractor}, which produces instances of this record.</p>
 *
 * @param relationAuthority exact physical base and typed relation selected at compilation
 * @param constraint    predicate constraint extracted from the plan (may be {@link Constraint#EMPTY})
 * @param tableColumns  column names visible in this table scan
 * @param readBinding   selected connector source shared by planning and split enumeration;
 *                      empty only for descriptors without a metadata-backed planning table
 * @param stableRowId whether the protected target stage must read its original internal row ID
 */
public record SplitSourceDescriptor(
        PlanningRelationAuthority relationAuthority,
        Constraint constraint,
        List<String> tableColumns,
        Optional<ConnectorReadSelection> readBinding,
        boolean stableRowId) {

    public SplitSourceDescriptor(PlanningRelationAuthority relationAuthority, Constraint constraint,
            List<String> tableColumns, Optional<ConnectorReadSelection> readBinding) {
        this(relationAuthority, constraint, tableColumns, readBinding, false);
    }

    public SplitSourceDescriptor {
        java.util.Objects.requireNonNull(relationAuthority, "relationAuthority");
        tableColumns = tableColumns != null ? List.copyOf(tableColumns) : List.of();
        java.util.Objects.requireNonNull(readBinding, "readBinding");
        if (stableRowId) {
            var selected = readBinding.orElseThrow();
            if (relationAuthority.relation().metadataKind().isPresent() || selected.snapshotId().isEmpty()
                    || !(selected.handle().supportsStableRowUpdate() || selected.handle().supportsStableRowTake())
                    || selected.handle().incrementalRange().isPresent()
                    || !selected.declaration().requireExactDeclaration().columns().equals(tableColumns)) {
                throw new IllegalArgumentException("Stable row ID requires an exact protected target scan");
            }
        }
        if (relationAuthority.relation().metadataKind().isPresent()) {
            var declaration = readBinding.orElseThrow(() ->
                    new IllegalArgumentException("Metadata split requires its compiled selection"));
            var display = relationAuthority.display();
            if (!declaration.declaration().metadata().table().equals(
                    new SchemaTableName(display.schema(), display.table()))) {
                throw new IllegalArgumentException("Metadata split declaration differs from its typed authority");
            }
        }
    }

    public String catalogName() { return relationAuthority.base().catalog(); }
    public String schemaName() { return relationAuthority.base().schema(); }
    public String tableName() { return relationAuthority.relation().displayName(); }

    /** Constraint replacement never loses the original typed source authority. */
    public SplitSourceDescriptor withConstraint(Constraint selected) {
        return new SplitSourceDescriptor(relationAuthority, selected, tableColumns, readBinding, stableRowId);
    }

    /**
     * Returns the fully-qualified table name (catalog.schema.table).
     */
    public String qualifiedName() {
        return relationAuthority.display().toString();
    }
}
