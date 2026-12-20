package org.pangrova.planner.metadata;

import org.pangrova.connector.api.enums.DeleteMutationMode;
import org.pangrova.connector.api.enums.MergeMutationMode;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rel.core.TableScan;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.planner.metadata.catalog.MetadataResolvedTable;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;

/** Validates compiled table identity before metadata, policy, rewrite or serialization access. */
@Internal
public final class PlanTable {
    /** Read only on an already authorized target scan, never part of its declared schema. */
    public static final String STABLE_ROW_ID = ConnectorTableHandle.STABLE_ROW_ID;

    private PlanTable() {}

    /** Returns the table attached to the compiled relation, never a fresh catalog lookup. */
    public static RelOptTable require(RelNode relation) {
        if (relation == null) {
            throw invalid("Compiled relation is absent");
        }
        RelOptTable table;
        if (relation instanceof TableScan scan) {
            table = scan.getTable();
        } else if (relation instanceof TableModify modify) {
            table = modify.getTable();
        } else {
            throw invalid("Compiled relation does not carry a table: " + relation.getRelTypeName());
        }
        if (table == null) {
            throw invalid("Compiled table identity is absent: " + relation.getRelTypeName());
        }
        return table;
    }

    /** Uses the typed relation captured by the compiled table, not a decorated-name parser. */
    public static PlanningRelationAuthority requireReadAuthority(TableScan scan) {
        var table = require(scan);
        var display = QualifiedTableName.resolve(table.getQualifiedName());
        var resolved = table instanceof org.apache.calcite.prepare.RelOptTableImpl
                ? table.unwrap(MetadataResolvedTable.class) : null;
        if (resolved != null && resolved.relationAuthority().isPresent()) {
            var authority = resolved.relationAuthority().orElseThrow();
            if (!authority.display().equals(display)) {
                throw invalid("Compiled relation does not match its typed authority");
            }
            return authority;
        }
        if (display.table().indexOf('$') >= 0) {
            throw invalid("Metadata relation requires compiled typed authority");
        }
        return PlanningRelationAuthority.physical(display);
    }

    /** Mutation planning follows the immutable selected connector handle, not a format-name heuristic. */
    public static DeleteMutationMode deleteMutationMode(TableModify modify) {
        return selectedHandle(modify).map(ConnectorTableHandle::plannedDeleteMode)
                .orElse(DeleteMutationMode.COPY_ON_WRITE);
    }

    public static boolean requiresStableRowIdentity(TableModify modify) {
        return selectedHandle(modify).map(ConnectorTableHandle::requiresStableRowIdentity).orElse(false);
    }

    /** An UPDATE assignment requires the connector's exact selected stable-row capability. */
    public static boolean usesStableRowUpdate(TableModify modify) {
        return (modify.getOperation() == TableModify.Operation.UPDATE
                || (modify.getOperation() == TableModify.Operation.MERGE
                    && modify.getUpdateColumnList() != null && !modify.getUpdateColumnList().isEmpty()))
                && selectedHandle(modify).filter(ConnectorTableHandle::supportsStableRowUpdate).isPresent();
    }

    public static MergeMutationMode mergeMutationMode(TableModify modify) {
        return selectedHandle(modify).map(ConnectorTableHandle::mergeMutationMode)
                .orElse(MergeMutationMode.COPY_ON_WRITE);
    }

    public static java.util.List<String> mutationKeyColumns(TableModify modify) {
        return selectedHandle(modify).map(ConnectorTableHandle::mutationKeyColumns).orElse(java.util.List.of());
    }

    /** The optimizer may remove only an identity projection from an original ordered MERGE join. */
    public static org.apache.calcite.rel.logical.LogicalProject originalMergeProjection(TableModify modify) {
        var input = modify.getInput();
        if (input instanceof org.apache.calcite.rel.logical.LogicalProject project
                && project.getInput() instanceof org.apache.calcite.rel.logical.LogicalJoin) return project;
        if (mergeMutationMode(modify) == MergeMutationMode.ORDERED_ACTIONS
                && input instanceof org.apache.calcite.rel.logical.LogicalJoin join) {
            var fields = java.util.stream.IntStream.range(0, join.getRowType().getFieldCount())
                    .mapToObj(index -> (org.apache.calcite.rex.RexNode) org.apache.calcite.rex.RexInputRef.of(
                            index, join.getRowType())).toList();
            return org.apache.calcite.rel.logical.LogicalProject.create(join, java.util.List.of(), fields,
                    join.getRowType());
        }
        throw invalid("Protected MERGE requires a project over its source/target join");
    }

    /** Exact compiled target, including its version and table incarnation when supplied by the connector. */
    public static java.util.Optional<ConnectorTableHandle> selectedHandle(TableModify modify) {
        var selected = require(modify).unwrap(MetadataResolvedTable.class);
        return selected == null ? java.util.Optional.empty() : selected.selectedReadBinding()
                .map(org.pangrova.connector.api.metadata.table.ConnectorReadSelection::handle);
    }

    private static PangrovaException invalid(String message) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }
}
