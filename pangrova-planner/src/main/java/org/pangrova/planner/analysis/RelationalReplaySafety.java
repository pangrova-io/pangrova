package org.pangrova.planner.analysis;

import java.util.Locale;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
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
        if (node instanceof TableModify) {
            return false;
        }
        var inspector = new Inspector();
        node.accept(inspector);
        return inspector.safe && node.getInputs().stream().allMatch(RelationalReplaySafety::cacheable);
    }

    private static final class Inspector extends RexShuttle {
        private boolean safe = true;

        @Override
        public RexNode visitCall(RexCall call) {
            boolean callStable = stable(call.getOperator());
            safe = safe && callStable;
            return super.visitCall(call);
        }

        @Override
        public RexNode visitSubQuery(RexSubQuery subQuery) {
            boolean subqueryStable = stable(subQuery.getOperator()) && cacheable(subQuery.rel);
            safe = safe && subqueryStable;
            return super.visitSubQuery(subQuery);
        }
    }
}
