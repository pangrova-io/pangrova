package org.pangrova.planner.metadata;

import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rel.core.TableScan;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle.DeleteMutationMode;
import org.pangrova.planner.metadata.catalog.MetadataResolvedTable;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;

/** Validates compiled table identity before metadata, policy, rewrite or serialization access. */
@Internal
public final class PlanTable {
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
        var table = require(modify);
        var selected = table.unwrap(MetadataResolvedTable.class);
        return selected == null ? DeleteMutationMode.COPY_ON_WRITE : selected.selectedReadBinding()
                .map(binding -> binding.handle().deleteMutationMode()).orElse(DeleteMutationMode.COPY_ON_WRITE);
    }

    private static PangrovaException invalid(String message) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }
}
