package org.pangrova.planner.analysis;

import java.util.Locale;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.SetOp;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexOver;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.SqlOperator;

/** Distinguishes stable source expressions from calls that depend on an individual execution. */
final class RelationalReplaySafety {

    private RelationalReplaySafety() {}

    static boolean stable(SqlOperator operator) {
        if (!operator.isDeterministic() || operator.isDynamicFunction()) {
            return false;
        }
        String name = operator.getName().toLowerCase(Locale.ROOT);
        return !(name.startsWith("ai_") || name.startsWith("ai:")
                || name.startsWith("file_") || name.startsWith("file:"));
    }

    static boolean cacheable(RelNode node) {
        return stableInput(node, false);
    }

    /** A repeated MERGE input must produce the same multiset for each independent exchange. */
    static boolean mergeInput(RelNode node, boolean repeated) {
        return stableInput(node, repeated);
    }

    private static boolean stableInput(RelNode node, boolean repeated) {
        if (node instanceof TableModify || (repeated && !repeatableShape(node))) {
            return false;
        }
        var inspector = new Inspector(repeated);
        node.accept(inspector);
        return inspector.safe && node.getInputs().stream().allMatch(input -> stableInput(input, repeated));
    }

    private static boolean repeatableShape(RelNode node) {
        // ORDER BY alone preserves every row. Neither collation nor planner key estimates
        // prove a total order at a LIMIT/OFFSET boundary. Sample and Window also need
        // a shared materialization before separate branches can safely consume them.
        if (node instanceof Sort sort) return sort.fetch == null && sort.offset == null;
        if (node instanceof Aggregate aggregate) {
            return aggregate.getAggCallList().stream().allMatch(RelationalReplaySafety::repeatableAggregate);
        }
        return node instanceof TableScan || node instanceof Values || node instanceof Project
                || node instanceof Filter || node instanceof Join || node instanceof SetOp;
    }

    private static boolean repeatableAggregate(AggregateCall call) {
        if (call.isApproximate() || !stable(call.getAggregation())) return false;
        return switch (call.getAggregation().getKind()) {
            case COUNT, MIN, MAX -> true;
            default -> false;
        };
    }

    private static final class Inspector extends RexShuttle {
        private final boolean repeated;
        private boolean safe = true;

        private Inspector(boolean repeated) {
            this.repeated = repeated;
        }

        @Override
        public RexNode visitOver(RexOver over) {
            if (repeated) safe = false;
            return super.visitOver(over);
        }

        @Override
        public RexNode visitCall(RexCall call) {
            boolean callStable = stable(call.getOperator());
            safe = safe && callStable;
            return super.visitCall(call);
        }

        @Override
        public RexNode visitSubQuery(RexSubQuery subQuery) {
            boolean subqueryStable = stable(subQuery.getOperator()) && stableInput(subQuery.rel, repeated);
            safe = safe && subqueryStable;
            return super.visitSubQuery(subQuery);
        }
    }
}
