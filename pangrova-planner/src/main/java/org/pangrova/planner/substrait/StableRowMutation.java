package org.pangrova.planner.substrait;

import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.prepare.RelOptTableImpl;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.SingleRel;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalTableModify;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.logical.LogicalUnion;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.planner.metadata.PlanTable;
import org.pangrova.planner.substrait.enums.OriginalMergeAction;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.function.UnaryOperator;

/** Lower protected SET values and the target's original logical row ID into a single writer. */
@Internal
public final class StableRowMutation {
    private StableRowMutation() {}

    /** Every read has its own source lease before the writer sees any data. */
    public static LogicalTableModify stage(LogicalTableModify modify, UnaryOperator<RelNode> gather) {
        var rows = lower(modify, gather);
        return modify.copy(modify.getTraitSet(), List.of(new StagedRows(rows.getTraitSet(), rows)));
    }

    private static final class StagedRows extends SingleRel {
        private StagedRows(RelTraitSet traits, RelNode input) {
            super(input.getCluster(), traits, input);
        }

        @Override
        public RelNode copy(RelTraitSet traits, List<RelNode> inputs) {
            return new StagedRows(traits, sole(inputs));
        }
    }

    static RelNode input(LogicalTableModify modify) {
        return modify.getInput() instanceof StagedRows staged ? staged.getInput()
                : lower(modify, UnaryOperator.identity());
    }

    private static RelNode lower(LogicalTableModify modify, UnaryOperator<RelNode> gather) {
        var declaration = PlanTable.require(modify).getRowType();
        var names = declaration.getFieldNames();
        var updates = modify.getUpdateColumnList();
        if (!PlanTable.usesStableRowUpdate(modify) || updates == null || updates.isEmpty()
                || !names.containsAll(updates) || new HashSet<>(updates).size() != updates.size()
                || names.stream().anyMatch(PlanTable.STABLE_ROW_ID::equalsIgnoreCase)) {
            throw new IllegalArgumentException("Stable row assignments require distinct declared target columns");
        }
        var assignments = List.copyOf(updates);
        if (modify.getOperation() == TableModify.Operation.MERGE) return merge(modify, gather, names, assignments);
        if (!(modify.getInput() instanceof LogicalProject project)
                || project.getProjects().size() != names.size() + assignments.size()
                || !project.getVariablesSet().isEmpty()) {
            throw new IllegalArgumentException("Stable UPDATE requires the complete protected SET projection");
        }
        for (int i = 0; i < names.size(); i++) {
            if (!(project.getProjects().get(i) instanceof RexInputRef ref) || ref.getIndex() != i) {
                throw new IllegalArgumentException("Stable UPDATE requires the original target row");
            }
        }
        RelNode matched = gather.apply(extendTarget(modify, project.getInput()));
        return updated(modify, project, matched, names, assignments, UnaryOperator.identity());
    }

    private static RelNode extendTarget(LogicalTableModify modify, RelNode input) {
        if (input instanceof LogicalFilter filter) {
            return filter.copy(filter.getTraitSet(), extendTarget(modify, filter.getInput()), filter.getCondition());
        }
        if (input instanceof LogicalProject project && project.isMapping()
                && org.apache.calcite.rex.RexUtil.isIdentity(project.getProjects(), project.getInput().getRowType())
                && project.getRowType().equals(project.getInput().getRowType())) {
            return extendTarget(modify, project.getInput());
        }
        var target = PlanTable.require(modify);
        if (!(input instanceof LogicalTableScan scan) || !(scan.getTable() instanceof RelOptTableImpl table)
                || !table.getQualifiedName().equals(target.getQualifiedName())
                || !scan.getRowType().equals(target.getRowType())) {
            throw new IllegalArgumentException("Stable updates require one unmodified physical target scan");
        }
        var selected = table.unwrap(ConnectorReadSelection.class);
        if (selected == null || selected.state() != ReadSnapshotState.SNAPSHOT
                || selected.declaration().declarationEvidence() != TableDeclarationEvidence.EXACT
                || selected.handle().incrementalRange().isPresent()
                || !selected.equals(target.unwrap(ConnectorReadSelection.class))
                || !selected.handle().equals(PlanTable.selectedHandle(modify).orElseThrow())) {
            throw new IllegalArgumentException("Stable updates require the original exact target snapshot");
        }
        var type = scan.getCluster().getTypeFactory().builder().addAll(scan.getRowType().getFieldList())
                .add(PlanTable.STABLE_ROW_ID, SqlTypeName.BIGINT).nullable(false).build();
        return LogicalTableScan.create(scan.getCluster(), table.copy(type), scan.getHints());
    }

    private static RelNode updated(LogicalTableModify modify, LogicalProject project, RelNode matched,
            List<String> names, List<String> updates, UnaryOperator<RexNode> remap) {
        var fields = PlanTable.require(modify).getRowType().getFieldList();
        var builder = modify.getCluster().getRexBuilder();
        var values = new ArrayList<RexNode>();
        int tail = project.getProjects().size() - updates.size();
        for (int i = 0; i < names.size(); i++) {
            int index = updates.indexOf(names.get(i));
            if (index == -1) {
                values.add(RexInputRef.of(i, matched.getRowType()));
            } else {
                var value = remap.apply(project.getProjects().get(tail + index));
                values.add(builder.ensureType(fields.get(i).getType(), value, false));
            }
        }
        values.add(RexInputRef.of(names.size(), matched.getRowType()));
        return projectRows(matched, values, names);
    }

    private static RelNode projectRows(RelNode input, List<RexNode> values, List<String> names) {
        var output = new ArrayList<>(names);
        output.add(PlanTable.STABLE_ROW_ID);
        return LogicalProject.create(input, List.of(), values, output);
    }

    private static RelNode merge(LogicalTableModify modify, UnaryOperator<RelNode> gather, List<String> names,
            List<String> assignments) {
        var action = OriginalMergeAction.selected(modify);
        var project = PlanTable.originalMergeProjection(modify);
        var original = (LogicalJoin) project.getInput();
        int sourceWidth = original.getLeft().getRowType().getFieldCount();
        int targetWidth = names.size() + 1;
        if (!action.updates() || original.getJoinType() != (action.inserts() ? JoinRelType.LEFT : JoinRelType.INNER)
                || project.getProjects().size() < names.size() + assignments.size()) {
            throw new IllegalArgumentException("Stable MERGE requires the protected matched UPDATE action");
        }
        var target = gather.apply(extendTarget(modify, original.getRight()));
        var source = gather.apply(original.getLeft());
        var joined = original.copy(original.getTraitSet(), original.getCondition(), source, target,
                original.getJoinType(), original.isSemiJoinDone());
        var builder = original.getCluster().getRexBuilder();
        var swapped = DmlMergeJoinRewriter.swapToTargetFirstLeftJoin(joined, builder);
        var checked = new MergeMutationLowering.SingleMatch(swapped.getTraitSet(), swapped);
        var marker = RexInputRef.of(targetWidth + sourceWidth, swapped.getRowType());
        var matched = LogicalFilter.create(checked, builder.makeCall(SqlStdOperatorTable.IS_NOT_NULL, marker));
        var updates = updated(modify, project, matched, names, assignments, value -> value.accept(new RexShuttle() {
            @Override
            public RexNode visitInputRef(RexInputRef ref) {
                int ordinal = ref.getIndex() < sourceWidth
                        ? targetWidth + ref.getIndex() : ref.getIndex() - sourceWidth;
                return RexInputRef.of(ordinal, swapped.getRowType());
            }
        }));
        if (!action.inserts()) return updates;
        var anti = joined.copy(joined.getTraitSet(), joined.getCondition(), source, target,
                JoinRelType.ANTI, joined.isSemiJoinDone());
        var fields = PlanTable.require(modify).getRowType().getFieldList();
        var values = new ArrayList<RexNode>();
        for (int i = 0; i < names.size(); i++) {
            var value = project.getProjects().get(i);
            if (RelOptUtil.InputFinder.bits(value).stream().anyMatch(index -> index >= sourceWidth)) {
                throw new IllegalArgumentException("MERGE INSERT cannot reference an unmatched target");
            }
            values.add(builder.ensureType(fields.get(i).getType(), value, false));
        }
        values.add(builder.makeNullLiteral(builder.getTypeFactory().createSqlType(SqlTypeName.BIGINT)));
        var inserts = projectRows(anti, values, names);
        var rows = LogicalUnion.create(List.of(updates, inserts), true);
        var order = new RelFieldCollation(names.size(), RelFieldCollation.Direction.ASCENDING,
                RelFieldCollation.NullDirection.LAST);
        return LogicalSort.create(rows, RelCollations.of(order), null, null);
    }
}
