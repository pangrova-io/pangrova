package org.pangrova.planner.analysis;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalValues;

import java.math.BigDecimal;
import java.util.ArrayList;

/**
 * Static plan-shape predicates used by the coordinator to detect special
 * plan forms (constant folds, LIMIT 0, MERGE, UNNEST) before dispatch.
 */
final class PlanShapeChecks {

    private PlanShapeChecks() {
    }

    /**
     * Returns true if the given RelNode is a folded constant — a LogicalValues
     * with no inputs, produced by the constant folding step in plan().
     */
    static boolean isFoldedConstant(RelNode relNode) {
        return relNode instanceof org.apache.calcite.rel.logical.LogicalValues
                && relNode.getInputs().isEmpty();
    }

    /**
     * Checks whether the plan is a tableless constant expression (no TableScan,
     * TableModify, or Exchange anywhere in the tree). This covers both fully-folded
     * LogicalValues and expressions that the registered reduction rules retain
     * for the sole Native execution path.
     */
    static boolean isTablelessConstant(RelNode node) {
        if (node instanceof org.apache.calcite.rel.core.TableScan
                || node instanceof org.apache.calcite.rel.core.TableModify
                || node instanceof org.apache.calcite.rel.core.Exchange) {
            return false;
        }
        for (RelNode input : node.getInputs()) {
            if (!isTablelessConstant(input)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Returns true for an exact literal zero FETCH, without narrowing BIGINT.
     */
    static boolean isZeroFetchSort(RelNode relNode) {
        if (!(relNode instanceof org.apache.calcite.rel.core.Sort sort)) {
            return false;
        }
        if (sort.fetch == null) {
            return false;
        }
        if (sort.fetch instanceof org.apache.calcite.rex.RexLiteral literal) {
            BigDecimal fetch = literal.getValueAs(BigDecimal.class);
            return fetch != null && fetch.signum() == 0;
        }
        return false;
    }

    /**
     * Applies the existing serializer's zero-fetch semantics before exchange
     * edges or scan ownership are computed. Only the zero-fetch subtree is
     * empty: parent aggregates, joins and other operators remain unchanged.
     * The caller's validated relational plan and its ordinal types are preserved.
     */
    static RelNode pruneZeroFetchSorts(RelNode node) {
        if (node instanceof LogicalSort && isZeroFetchSort(node)) {
            return LogicalValues.createEmpty(node.getCluster(), node.getRowType());
        }
        var original = node.getInputs();
        ArrayList<RelNode> inputs = null;
        for (int index = 0; index < original.size(); index++) {
            RelNode input = original.get(index);
            RelNode rewritten = pruneZeroFetchSorts(input);
            if (rewritten != input) {
                if (inputs == null) {
                    inputs = new ArrayList<>(original);
                }
                inputs.set(index, rewritten);
            }
        }
        return inputs == null ? node : node.copy(node.getTraitSet(), inputs);
    }

    /**
     * Returns true if the plan is a MERGE DML operation.
     * Used by the coordinator to skip split-count checks for MERGE.
     */
    static boolean isMergeOperation(RelNode relNode) {
        return relNode instanceof org.apache.calcite.rel.core.TableModify modify
                && modify.getOperation()
                        == org.apache.calcite.rel.core.TableModify.Operation.MERGE;
    }

    /**
     * Returns true if the plan contains an UNNEST/UNCOLLECT node.
     * The native layer does not support UNNEST; the coordinator handles it locally.
     */
    static boolean containsUnnest(RelNode node) {
        if (node instanceof org.apache.calcite.rel.core.Uncollect) {
            return true;
        }
        for (RelNode input : node.getInputs()) {
            if (containsUnnest(input)) {
                return true;
            }
        }
        return false;
    }
}
