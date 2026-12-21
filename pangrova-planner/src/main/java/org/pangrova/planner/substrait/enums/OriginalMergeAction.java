package org.pangrova.planner.substrait.enums;

import org.pangrova.connector.api.enums.MergeMutationMode;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelTrait;
import org.apache.calcite.plan.RelTraitDef;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalTableModify;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.parser.api.ast.statement.dml.MergeStatement;
import org.pangrova.planner.metadata.PlanTable;

/** Original parsed action shape, captured after policies and retained by typed Calcite copies. */
@Internal
public enum OriginalMergeAction implements RelTrait {
    NONE(false, false, false), INSERT(false, false, true), DELETE(true, false, false),
    UPDATE(false, true, false), DELETE_INSERT(true, false, true), UPDATE_INSERT(false, true, true);

    private final boolean deletes;
    private final boolean updates;
    private final boolean inserts;

    OriginalMergeAction(boolean deletes, boolean updates, boolean inserts) {
        this.deletes = deletes;
        this.updates = updates;
        this.inserts = inserts;
    }

    public boolean deletes() { return deletes; }
    public boolean updates() { return updates; }
    public boolean inserts() { return inserts; }

    public static OriginalMergeAction selected(LogicalTableModify modify) {
        var selected = modify.getTraitSet().getTrait(Definition.INSTANCE);
        return selected == null ? NONE : selected;
    }

    /** Assignment is internal compiler metadata, never an SQL hint or user-supplied format marker. */
    public static LogicalTableModify attach(LogicalTableModify modify, MergeStatement statement) {
        if (PlanTable.mergeMutationMode(modify) != MergeMutationMode.ORDERED_ACTIONS
                && !PlanTable.usesStableRowUpdate(modify)) return modify;
        boolean delete = false;
        boolean update = false;
        boolean insert = false;
        for (var clause : statement.clauses()) {
            if (clause instanceof MergeStatement.MergeClause.WhenMatchedDelete) {
                if (delete || update) throw new IllegalArgumentException("MERGE requires one matched action");
                delete = true;
            } else if (clause instanceof MergeStatement.MergeClause.WhenMatchedUpdate) {
                if (delete || update) throw new IllegalArgumentException("MERGE requires one matched action");
                update = true;
            } else if (clause instanceof MergeStatement.MergeClause.WhenNotMatchedInsert) {
                if (insert) throw new IllegalArgumentException("MERGE requires one unmatched action");
                insert = true;
            } else {
                throw new IllegalArgumentException("Original MERGE action is unsupported");
            }
        }
        var action = delete ? (insert ? DELETE_INSERT : DELETE)
                : update ? (insert ? UPDATE_INSERT : UPDATE) : insert ? INSERT : NONE;
        if (action == NONE) throw new IllegalArgumentException("MERGE has no action");
        return modify.copy(modify.getTraitSet().plus(action), modify.getInputs());
    }

    @Override public RelTraitDef<OriginalMergeAction> getTraitDef() { return Definition.INSTANCE; }
    @Override public boolean satisfies(RelTrait other) { return this == other; }
    @Override public void register(RelOptPlanner planner) { /* compiler-owned after optimization */ }

    private static final class Definition extends RelTraitDef<OriginalMergeAction> {
        private static final Definition INSTANCE = new Definition();

        @Override public Class<OriginalMergeAction> getTraitClass() { return OriginalMergeAction.class; }
        @Override public String getSimpleName() { return "originalMergeAction"; }
        @Override public RelNode convert(RelOptPlanner planner, RelNode rel, OriginalMergeAction to, boolean allow) {
            return null; // Never an optimization alternative.
        }
        @Override public boolean canConvert(RelOptPlanner planner, OriginalMergeAction from, OriginalMergeAction to) {
            return from == to;
        }
        @Override public OriginalMergeAction getDefault() { return NONE; }
    }
}
