package org.pangrova.planner.retrieval;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.SqlKind;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.planner.metadata.PlanTable;
import org.pangrova.planner.api.enums.RetrievalKind;
import org.pangrova.planner.api.exception.PlannerException;
import org.pangrova.planner.api.retrieval.RetrievalTopKPlanHint;
import org.pangrova.planner.cost.distribution.PangrovaExchange;
import org.pangrova.protocol.retrieval.FullTextRetrievalMarkers;

import java.util.List;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Exact live producer target; only typed retrieval may temporarily retain logical text markers. */
@Internal
public record FullTextProducerRequirement(List<String> sourceTable, String sourceColumn,
                                          String queryText, boolean hybrid) {
    public FullTextProducerRequirement {
        sourceTable = List.copyOf(sourceTable);
        if (sourceTable.size() != 3 || sourceTable.stream().anyMatch(String::isBlank)) {
            throw new IllegalArgumentException("Full-text producer requires a qualified source");
        }
        requireText(sourceColumn, "sourceColumn");
        requireText(queryText, "queryText");
    }

    /** Requires a single bounded score sort and equivalent direct positive MATCH predicates. */
    public void requirePlan(RelNode root, List<RetrievalTopKPlanHint> hints) {
        if (hints.size() != 1) {
            throw invalid("Full-text producer requires one typed Top-K hint");
        }
        var hint = hints.get(0);
        if (hybrid ? hint.kind() != RetrievalKind.VECTOR
                : hint.kind() != RetrievalKind.FULL_TEXT || !hint.sourceKey().equals("FULL_TEXT:" + sourceColumn)) {
            throw invalid("Full-text producer score differs from its retrieval intent");
        }
        RelNode top = root;
        if (top instanceof PangrovaExchange exchange) {
            top = exchange.getInput();
        } else if (hybrid) {
            throw invalid("Hybrid retrieval requires a producer exchange");
        }
        if (top instanceof LogicalProject trim && trim.getInput() instanceof LogicalSort
                && trim.getProjects().stream().allMatch(RexInputRef.class::isInstance)) {
            top = trim.getInput();
        }
        if (!(top instanceof LogicalSort sort) || !(sort.getInput() instanceof LogicalProject score)
                || hint.scoreFieldIndex() >= score.getProjects().size()) {
            throw invalid("Full-text producer requires a projected bounded score");
        }
        int permittedScore = hybrid ? -1 : hint.scoreFieldIndex();
        if (!hybrid) {
            RexNode expression = score.getProjects().get(permittedScore);
            if (!(expression instanceof RexCall call)
                    || !call.getOperator().getName().equalsIgnoreCase("BM25_SCORE")) {
                throw invalid("Full-text producer requires its declared BM25 score");
            }
            requireExactCall(call, score.getInput());
        }
        if (requireMarkers(score, permittedScore) == 0) {
            throw invalid("Full-text retrieval requires an equivalent positive MATCH predicate");
        }
    }

    private int requireMarkers(RelNode node, int permittedScore) {
        if (node instanceof LogicalProject project) {
            for (int index = 0; index < project.getProjects().size(); index++) {
                if (index != permittedScore && containsMarker(project.getProjects().get(index))) {
                    throw invalid("Only the bound BM25 score can be projected");
                }
            }
            return requireMarkers(project.getInput(), -1);
        }
        if (node instanceof LogicalFilter filter) {
            return Math.addExact(requirePositive(filter.getCondition(), filter.getInput()),
                    requireMarkers(filter.getInput(), -1));
        }
        if (!(node instanceof LogicalTableScan scan)
                || !PlanTable.require(scan).getQualifiedName().equals(sourceTable)) {
            throw invalid("Full-text producer requires the exact single named source");
        }
        return 0;
    }

    private int requirePositive(RexNode expression, RelNode input) {
        if (expression instanceof RexCall call && call.getKind() == SqlKind.AND) {
            return call.getOperands().stream().mapToInt(operand -> requirePositive(operand, input)).sum();
        }
        if (expression instanceof RexCall call && call.getOperator().getName().equalsIgnoreCase("MATCH")) {
            requireExactCall(call, input);
            return 1;
        }
        if (containsMarker(expression)) {
            throw invalid("MATCH is supported only as an equivalent positive conjunct");
        }
        // Native BM25 currently truncates posting candidates before scan predicates.
        // A residual SQL or row-policy filter could otherwise silently reduce recall.
        if (!expression.isAlwaysTrue()) {
            throw invalid("Residual full-text predicates require filtering before bounded candidate selection");
        }
        return 0;
    }

    private void requireExactCall(RexCall call, RelNode input) {
        var operands = call.getOperands();
        if (operands.size() != 2 || !(operands.get(0) instanceof RexInputRef reference)
                || !(operands.get(1) instanceof RexLiteral literal)
                || !queryText.equals(literal.getValueAs(String.class))
                || !sourceColumn.equals(directSourceColumn(input, reference.getIndex()))) {
            throw invalid("Full-text marker differs from the exact source column or literal query");
        }
    }

    private String directSourceColumn(RelNode node, int field) {
        if (field < 0 || field >= node.getRowType().getFieldCount()) {
            throw invalid("Full-text source column is out of bounds");
        }
        if (node instanceof LogicalFilter filter) {
            return directSourceColumn(filter.getInput(), field);
        }
        if (node instanceof LogicalProject project && project.getProjects().get(field) instanceof RexInputRef ref) {
            return directSourceColumn(project.getInput(), ref.getIndex());
        }
        if (node instanceof LogicalTableScan scan && PlanTable.require(scan).getQualifiedName().equals(sourceTable)) {
            return scan.getRowType().getFieldNames().get(field);
        }
        throw invalid("Full-text retrieval requires the unmodified source column");
    }

    private static boolean containsMarker(RexNode expression) {
        if (expression instanceof RexSubQuery) {
            return true;
        }
        if (expression instanceof RexCall call) {
            return FullTextRetrievalMarkers.isMarker(call.getOperator().getName())
                    || call.getOperands().stream().anyMatch(FullTextProducerRequirement::containsMarker);
        }
        return expression instanceof RexFieldAccess access && containsMarker(access.getReferenceExpr());
    }

    private static PlannerException invalid(String message) {
        return new PlannerException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }
}
