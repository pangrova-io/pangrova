package org.pangrova.server.coordinator.governance;

import org.pangrova.coordinator.query.statement.dml.DmlExpressionEvaluator;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.quality.QualityRuleExecutor;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.ast.expression.BinaryExpression;
import org.pangrova.parser.api.ast.expression.IsNullExpression;
import org.pangrova.parser.api.ast.expression.UnaryMinusExpression;
import org.pangrova.types.value.TypedRow;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Supplements the authorized committed read with a closed, source-free append when provable. */
public final class InsertQualityRuleExecutor implements QualityRuleExecutor {
    private static final Logger LOG = LoggerFactory.getLogger(InsertQualityRuleExecutor.class);
    private final QualityRuleExecutor committed;
    private final Supplier<List<TypedRow>> input;
    private final String queryId;

    public InsertQualityRuleExecutor(QualityRuleExecutor committed, Supplier<List<TypedRow>> input, String queryId) {
        this.committed = committed;
        this.input = input;
        this.queryId = queryId;
    }

    @Override
    public QualityCheckResult execute(DataQualityRule rule) {
        // First preserve the normal per-rule authorization, Worker execution, and sample pin.
        var result = committed.execute(rule);
        long started = System.nanoTime();
        if (result.passed()) {
            var rows = input.get();
            if (!rows.isEmpty()) {
                var predicate = QualityReadSql.expression(rule.checkExpression());
                if (supported(predicate, rows.get(0).columnNames())) {
                    long failed = rows.stream()
                            .filter(row -> !DmlExpressionEvaluator.evaluateBooleanExpr(predicate, row)).count();
                    return measured(result, Math.addExact(result.totalRows(), rows.size()), failed, started,
                            "COMMITTED_AND_APPEND", failed == 0 ? null : "Candidate INSERT failed quality rule");
                }
            }
        }
        return measured(result, result.totalRows(), result.failedRows(), started,
                "COMMITTED_ONLY", result.errorMessage());
    }

    private QualityCheckResult measured(QualityCheckResult original, long total, long failed, long started,
            String scope, String detail) {
        long elapsed = Math.addExact(original.executionTimeMs(), TimeUnit.NANOSECONDS.toMillis(
                Math.max(0L, System.nanoTime() - started)));
        LOG.info("event=write_quality_measured queryId={} ruleId={} scope={} totalRows={} failedRows={}",
                queryId, original.ruleId(), scope, total, failed);
        String diagnostic = "scope=" + scope + (detail == null ? "" : " " + detail);
        return new QualityCheckResult(original.resultId(), original.ruleId(), original.ruleName(),
                original.tableName(), original.severity(), Instant.now(), original.passed() && failed == 0,
                total, failed, elapsed, diagnostic, original.tableId());
    }

    private static boolean supported(Expression predicate, Set<String> columns) {
        if (predicate instanceof IsNullExpression test) return column(test.operand(), columns);
        if (!(predicate instanceof BinaryExpression comparison)) return false;
        return switch (comparison.operator()) {
            case EQUAL, NOT_EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL ->
                operand(comparison.left(), columns) && operand(comparison.right(), columns);
            default -> false;
        };
    }

    private static boolean column(Expression operand, Set<String> columns) {
        return operand instanceof Identifier id && id.parts().size() == 1 && columns.contains(id.parts().get(0));
    }

    private static boolean operand(Expression operand, Set<String> columns) {
        if (column(operand, columns)) return true;
        if (operand instanceof Literal literal) return literal.value() instanceof LiteralValue.IntegerValue;
        return operand instanceof UnaryMinusExpression minus && minus.operand() instanceof Literal literal
                && literal.value() instanceof LiteralValue.IntegerValue integer && integer.value() != Long.MIN_VALUE;
    }
}
