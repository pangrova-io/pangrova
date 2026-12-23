package org.pangrova.planner.analysis;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.logical.LogicalAsofJoin;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.core.AsofJoin;
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rex.RexCorrelVariable;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.SqlAsofJoin;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.planner.api.exception.PlannerException;
import org.pangrova.planner.sqlnode.ExplicitTemporalJoin;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Conservative version-one admission before Calcite join rearrangement and decorrelation. */
public final class TemporalMatchPlanning {
    private TemporalMatchPlanning() {}

    public static boolean containsMatch(RelNode root) {
        if (root instanceof AsofJoin) return true;
        return root.getInputs().stream().anyMatch(TemporalMatchPlanning::containsMatch);
    }

    static boolean containsMatch(SqlNode root) {
        var found = new java.util.concurrent.atomic.AtomicBoolean();
        root.accept(new SqlBasicVisitor<Void>() {
            @Override
            public Void visit(SqlCall call) {
                if (call instanceof SqlAsofJoin) {
                    found.set(true);
                    return null;
                }
                return found.get() ? null : super.visit(call);
            }
        });
        return found.get();
    }

    static Optional<ExplicitTemporalJoin.Arguments> capture(SqlNode parsed) {
        var found = new ArrayList<ExplicitTemporalJoin.Arguments>();
        parsed.accept(new SqlBasicVisitor<Void>() {
            @Override
            public Void visit(SqlCall call) {
                if (call instanceof ExplicitTemporalJoin asof) found.add(asof.arguments());
                return super.visit(call);
            }
        });
        if (found.size() > 1) throw invalid("one explicit temporal join is supported per query");
        return found.stream().findFirst();
    }

    static RelNode bind(RelNode root, Optional<ExplicitTemporalJoin.Arguments> arguments) {
        requireNoDependentRewrites(root);
        if (arguments.isEmpty()) return root;
        var unbound = new ArrayList<LogicalAsofJoin>();
        collectUnbound(root, unbound);
        if (unbound.size() != 1) throw invalid("requires the original unambiguous Calcite ASOF relation");
        var original = unbound.get(0);
        var contract = arguments.orElseThrow();
        var right = original.getRight().getRowType();
        int sequence = requireColumn(right, contract.sequence());
        int observation = requireColumn(right, contract.observationId());
        var options = new ArrayList<>(List.of(Integer.toString(sequence), Integer.toString(observation),
                Long.toString(contract.toleranceNs()), Boolean.toString(contract.nearest())));
        contract.resourceBudget().ifPresent(budget -> {
            options.add(Long.toString(budget.rows()));
            options.add(Long.toString(budget.bytes()));
            budget.bucketWidthNs().ifPresent(width -> options.add(Long.toString(width)));
        });
        var hint = RelHint.builder(ExplicitTemporalJoin.PLANNER_HINT).hintOptions(options).build();
        var hints = new ArrayList<>(original.getHints());
        hints.add(hint);
        return replace(root, original, original.withHints(hints));
    }

    private static void collectUnbound(RelNode root, List<LogicalAsofJoin> unbound) {
        if (root instanceof LogicalAsofJoin match && match.getHints().stream().noneMatch(
                hint -> hint.hintName.equals(ExplicitTemporalJoin.PLANNER_HINT))) {
            unbound.add(match);
        }
        root.getInputs().forEach(input -> collectUnbound(input, unbound));
    }

    private static int requireColumn(RelDataType right, String field) {
        var matches = right.getFieldList().stream().filter(candidate -> candidate.getName().equalsIgnoreCase(field))
                .toList();
        if (matches.size() != 1) throw invalid("TIE_BREAK BY must identify one observation field");
        return matches.get(0).getIndex();
    }

    private static RelNode replace(RelNode node, RelNode original, RelNode bound) {
        if (node == original) return bound;
        var inputs = node.getInputs().stream().map(input -> replace(input, original, bound)).toList();
        return inputs.equals(node.getInputs()) ? node : node.copy(node.getTraitSet(), inputs);
    }

    private static PlannerException invalid(String message) {
        return new PlannerException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, "ASOF " + message);
    }

    static void requireNoDependentRewrites(RelNode root) {
        var probe = new Probe();
        probe.inspect(root);
        if (probe.temporal && probe.dependent) {
            throw new PlannerException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "ASOF does not admit correlated or expression-subquery inputs");
        }
    }

    private static final class Probe extends RexShuttle {
        private final Set<RelNode> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        private boolean temporal;
        private boolean dependent;

        private void inspect(RelNode rel) {
            if (!visited.add(rel)) return;
            temporal |= rel instanceof AsofJoin;
            dependent |= rel instanceof Correlate || !rel.getVariablesSet().isEmpty();
            rel.accept(this);
            rel.getInputs().forEach(this::inspect);
        }

        @Override
        public RexNode visitSubQuery(RexSubQuery subQuery) {
            dependent = true;
            inspect(subQuery.rel);
            return subQuery;
        }

        @Override
        public RexNode visitCorrelVariable(RexCorrelVariable variable) {
            dependent = true;
            return variable;
        }
    }
}
