package org.pangrova.planner.substrait;

import org.pangrova.planner.substrait.enums.OriginalMergeAction;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalTableModify;
import org.apache.calcite.rel.logical.LogicalUnion;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.pangrova.connector.api.enums.RowMutationAction;
import org.pangrova.planner.metadata.PlanTable;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.SingleRel;

/** One original MERGE writer receives explicit typed actions; no copy-on-write survivors. */
public final class MergeMutationLowering {
    static final String ACTION_FIELD = "__pangrova_mutation_action";
    private static final String PHASE_FIELD = "__pangrova_mutation_phase";

    private MergeMutationLowering() {}

    /** Expand branches once, while each occurrence can still receive its own exchange. */
    public static LogicalTableModify stage(LogicalTableModify modify) {
        var contract = OriginalMergeAction.selected(modify);
        if (contract == OriginalMergeAction.NONE) {
            throw new IllegalArgumentException("Ordered MERGE requires its selected action");
        }
        var actions = lower(modify, contract);
        return modify.copy(modify.getTraitSet(), List.of(new StagedActions(actions.getTraitSet(), actions, contract)));
    }

    static final class StagedActions extends SingleRel {
        private final OriginalMergeAction contract;

        private StagedActions(RelTraitSet traits, RelNode actions, OriginalMergeAction contract) {
            super(actions.getCluster(), traits, actions);
            this.contract = contract;
        }

        RelNode require(OriginalMergeAction selected) {
            if (contract != selected) throw new IllegalArgumentException("Ordered MERGE action changed");
            return getInput();
        }

        @Override
        public RelNode copy(RelTraitSet traits, List<RelNode> inputs) {
            return new StagedActions(traits, sole(inputs), contract);
        }
    }

    // Each copied matched branch must retain LEFT_SINGLE, even when the same
    // logical join appears in both the delete and insert halves of a key move.
    static final class SingleMatch extends SingleRel {
        private SingleMatch(RelTraitSet traits, LogicalJoin join) {
            super(join.getCluster(), traits, join);
            if (join.getJoinType() != JoinRelType.LEFT) throw new IllegalArgumentException("Expected left join");
        }

        @Override
        public RelNode copy(RelTraitSet traits, List<RelNode> inputs) {
            return new SingleMatch(traits, (LogicalJoin) sole(inputs));
        }
    }

    static RelNode lower(LogicalTableModify modify, OriginalMergeAction contract) {
        var project = PlanTable.originalMergeProjection(modify);
        var join = (LogicalJoin) project.getInput();
        var target = PlanTable.require(modify).getRowType();
        var names = target.getFieldNames();
        var keys = PlanTable.mutationKeyColumns(modify);
        if (keys.isEmpty() || !names.containsAll(keys) || names.contains(ACTION_FIELD) || names.contains(PHASE_FIELD)) {
            throw new IllegalArgumentException("Original MERGE needs an exact distinct key and action layout");
        }
        List<RelNode> branches = new ArrayList<>();
        if (contract.deletes() || contract.updates()) {
            branches.addAll(matched(modify, project, join, contract, names, keys));
        }
        if (contract.inserts()) branches.add(inserted(project, join, names, target.getFieldList()));
        RelNode combined = branches.size() == 1 ? branches.get(0) : LogicalUnion.create(branches, true);
        return sortActions(combined, names, keys);
    }

    private static List<RelNode> matched(LogicalTableModify modify, LogicalProject project, LogicalJoin original,
            OriginalMergeAction contract, List<String> names, List<String> keys) {
        var builder = original.getCluster().getRexBuilder();
        var join = DmlMergeJoinRewriter.swapToTargetFirstLeftJoin(original, builder);
        var checked = new SingleMatch(join.getTraitSet(), join);
        int targetWidth = names.size();
        int sourceWidth = original.getLeft().getRowType().getFieldCount();
        var marker = RexInputRef.of(targetWidth + sourceWidth, join.getRowType());
        var matched = LogicalFilter.create(checked, builder.makeCall(SqlStdOperatorTable.IS_NOT_NULL, marker));
        List<RexNode> old = refs(matched, targetWidth);
        if (contract.deletes()) {
            return List.of(actionProject(matched, old, names, literal(builder, RowMutationAction.DELETE)));
        }
        List<String> updated = modify.getUpdateColumnList();
        if (updated == null || updated.isEmpty()) {
            throw new IllegalArgumentException("Missing original MERGE assignments");
        }
        List<RexNode> next = updatedValues(modify, project, join, old, names, updated, sourceWidth);
        if (keys.stream().noneMatch(updated::contains)) {
            return List.of(actionProject(matched, next, names, literal(builder, RowMutationAction.UPDATE_AFTER)));
        }
        var equalKeys = keys.stream().map(key -> builder.makeCall(SqlStdOperatorTable.IS_NOT_DISTINCT_FROM,
                old.get(names.indexOf(key)), next.get(names.indexOf(key)))).toList();
        var sameKey = RexUtil.composeConjunction(builder, equalKeys);
        var oldDelete = LogicalFilter.create(matched, builder.makeCall(SqlStdOperatorTable.NOT, sameKey));
        var newAction = builder.makeCall(SqlStdOperatorTable.CASE, sameKey,
                literal(builder, RowMutationAction.UPDATE_AFTER), literal(builder, RowMutationAction.INSERT));
        return List.of(actionProject(oldDelete, old, names, literal(builder, RowMutationAction.DELETE)),
                actionProject(matched, next, names, newAction));
    }

    private static List<RexNode> updatedValues(LogicalTableModify modify, LogicalProject project, LogicalJoin join,
            List<RexNode> old, List<String> names, List<String> updated, int sourceWidth) {
        var builder = join.getCluster().getRexBuilder();
        int tail = project.getProjects().size() - updated.size();
        if (tail < names.size()) throw new IllegalArgumentException("Missing original MERGE row projection");
        List<RexNode> result = new ArrayList<>(old);
        var targetFields = PlanTable.require(modify).getRowType().getFieldList();
        for (int i = 0; i < updated.size(); i++) {
            int output = names.indexOf(updated.get(i));
            if (output < 0) throw new IllegalArgumentException("MERGE changed an unknown target column");
            var value = project.getProjects().get(tail + i).accept(new RexShuttle() {
                @Override public RexNode visitInputRef(RexInputRef ref) {
                    int ordinal = ref.getIndex() < sourceWidth ? names.size() + ref.getIndex()
                            : ref.getIndex() - sourceWidth;
                    return RexInputRef.of(ordinal, join.getRowType());
                }
            });
            result.set(output, builder.makeAbstractCast(targetFields.get(output).getType(), value));
        }
        return result;
    }

    private static RelNode inserted(LogicalProject project, LogicalJoin original, List<String> names,
            List<org.apache.calcite.rel.type.RelDataTypeField> targetFields) {
        var anti = original.copy(original.getTraitSet(), original.getCondition(), original.getLeft(),
                original.getRight(), JoinRelType.ANTI, original.isSemiJoinDone());
        var builder = anti.getCluster().getRexBuilder();
        int sourceWidth = anti.getRowType().getFieldCount();
        List<RexNode> values = new ArrayList<>();
        for (int i = 0; i < names.size(); i++) {
            var value = project.getProjects().get(i);
            if (!RelOptUtil.InputFinder.bits(value).stream().allMatch(index -> index < sourceWidth)) {
                throw new IllegalArgumentException("Original MERGE insert references the unmatched target");
            }
            values.add(builder.makeAbstractCast(targetFields.get(i).getType(), value));
        }
        return actionProject(anti, values, names, literal(builder, RowMutationAction.INSERT));
    }

    private static List<RexNode> refs(RelNode rel, int count) {
        return java.util.stream.IntStream.range(0, count).mapToObj(i -> (RexNode) RexInputRef.of(i, rel.getRowType()))
                .toList();
    }

    private static RelNode actionProject(RelNode source, List<RexNode> values, List<String> names, RexNode action) {
        var columns = new ArrayList<>(names);
        columns.add(ACTION_FIELD);
        var expressions = new ArrayList<>(values);
        expressions.add(action);
        return LogicalProject.create(source, List.of(), expressions, columns);
    }

    private static RexNode literal(RexBuilder builder, RowMutationAction action) {
        return builder.makeExactLiteral(BigDecimal.valueOf(action.code()),
                builder.getTypeFactory().createSqlType(SqlTypeName.INTEGER));
    }

    private static RelNode sortActions(RelNode input, List<String> names, List<String> keys) {
        int action = names.size();
        int phase = action + 1;
        var builder = input.getCluster().getRexBuilder();
        var fields = new ArrayList<>(input.getRowType().getFieldNames());
        fields.add(PHASE_FIELD);
        var expressions = new ArrayList<>(refs(input, phase));
        var isDelete = builder.makeCall(SqlStdOperatorTable.EQUALS, RexInputRef.of(action, input.getRowType()),
                literal(builder, RowMutationAction.DELETE));
        var integer = builder.getTypeFactory().createSqlType(SqlTypeName.INTEGER);
        expressions.add(builder.makeCall(SqlStdOperatorTable.CASE, isDelete,
                builder.makeExactLiteral(BigDecimal.ZERO, integer), builder.makeExactLiteral(BigDecimal.ONE, integer)));
        var expanded = LogicalProject.create(input, List.of(), expressions, fields);
        var ordering = new ArrayList<RelFieldCollation>();
        ordering.add(new RelFieldCollation(phase));
        keys.forEach(key -> ordering.add(new RelFieldCollation(names.indexOf(key))));
        var sorted = LogicalSort.create(expanded, RelCollations.of(ordering), null, null);
        return LogicalProject.create(sorted, List.of(), refs(sorted, phase), input.getRowType().getFieldNames());
    }
}
