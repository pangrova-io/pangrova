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
import org.pangrova.parser.api.ast.expression.InExpression;
import org.pangrova.parser.api.ast.expression.IsNullExpression;
import org.pangrova.parser.api.ast.expression.NotExpression;
import org.pangrova.parser.api.ast.expression.NotInExpression;
import org.pangrova.parser.api.ast.expression.TruthTestExpression;
import org.pangrova.parser.api.ast.expression.UnaryMinusExpression;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.value.TypedRow;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.Map;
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
                if (new PredicateScope(rows).accepts(predicate, 1)) {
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
        var evidence = original.measurement();
        if (evidence != null && "COMMITTED_AND_APPEND".equals(scope)) evidence = evidence.withAppend();
        return new QualityCheckResult(original.resultId(), original.ruleId(), original.ruleName(),
                original.tableName(), original.severity(), Instant.now(), original.passed() && failed == 0,
                total, failed, elapsed, diagnostic, original.tableId(), evidence);
    }

    /** Admit the entire tree before testing even one row, including short-circuited branches. */
    private static final class PredicateScope {
        private static final int MAX_DEPTH = 32;
        private static final int MAX_TERMS = 128;
        private final Map<String, Scalar> columns = new java.util.HashMap<>();
        private int remaining = MAX_TERMS;

        private PredicateScope(List<TypedRow> rows) {
            var names = rows.get(0).columnNames();
            for (var row : rows) {
                if (!names.equals(row.columnNames())) {
                    throw new IllegalArgumentException("Candidate INSERT rows disagree on their output columns");
                }
                row.values().forEach((name, value) -> columns.merge(name, Scalar.from(value), Scalar::merge));
            }
        }

        private boolean accepts(Expression predicate, int depth) {
            if (depth > MAX_DEPTH || remaining == 0) return false;
            remaining--;
            if (predicate instanceof IsNullExpression test) return column(test.operand()) != null;
            if (predicate instanceof NotExpression not) return accepts(not.expression(), depth + 1);
            if (predicate instanceof TruthTestExpression truth) return accepts(truth.operand(), depth + 1);
            if (predicate instanceof InExpression in) return membership(in.value(), in.list());
            if (predicate instanceof NotInExpression notIn) return membership(notIn.value(), notIn.list());
            if (!(predicate instanceof BinaryExpression binary)) {
                return Scalar.BOOLEAN.compatible(operand(predicate));
            }
            return switch (binary.operator()) {
                case AND, OR -> accepts(binary.left(), depth + 1) && accepts(binary.right(), depth + 1);
                case EQUAL, NOT_EQUAL -> comparison(binary, true);
                case GREATER_THAN, GREATER_THAN_OR_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL -> comparison(binary, false);
                default -> false;
            };
        }

        private boolean comparison(BinaryExpression binary, boolean equality) {
            var left = operand(binary.left());
            var right = operand(binary.right());
            if (left == null || !left.compatible(right)) return false;
            // Only column equality uses Native VARCHAR semantics. Do not order UTF-16 or pad CHAR constants.
            if (left.equals(Scalar.TEXT) || Scalar.TEXT.equals(right)) {
                return equality && (column(binary.left()) != null || column(binary.right()) != null);
            }
            return equality || !(left.equals(Scalar.BOOLEAN) || Scalar.BOOLEAN.equals(right));
        }

        private boolean membership(Expression value, List<Expression> elements) {
            var target = column(value);
            if (target == null || target.equals(Scalar.TEXT)
                    || elements.isEmpty() || elements.size() > remaining) return false;
            remaining -= elements.size();
            for (var element : elements) {
                var item = literal(element);
                if (!target.compatible(item) || Scalar.TEXT.equals(item)) return false;
                target = target.merge(item);
            }
            return true;
        }

        private Scalar column(Expression operand) {
            return operand instanceof Identifier id && id.parts().size() == 1
                    ? columns.get(id.parts().get(0)) : null;
        }

        private Scalar operand(Expression operand) {
            return operand instanceof Identifier ? column(operand) : literal(operand);
        }

        private static Scalar literal(Expression operand) {
            if (operand instanceof UnaryMinusExpression minus && minus.operand() instanceof Literal literal) {
                if (literal.value() instanceof LiteralValue.IntegerValue integer) {
                    return integer.value() == Long.MIN_VALUE ? null : Scalar.INTEGER;
                }
                if (literal.value() instanceof LiteralValue.DecimalValue decimal) {
                    return Scalar.decimal(decimal.value().scale());
                }
            }
            if (!(operand instanceof Literal literal)) return null;
            if (literal.value() instanceof LiteralValue.IntegerValue) return Scalar.INTEGER;
            if (literal.value() instanceof LiteralValue.BooleanValue) return Scalar.BOOLEAN;
            if (literal.value() instanceof LiteralValue.StringValue) return Scalar.TEXT;
            if (literal.value() instanceof LiteralValue.DecimalValue value) {
                return Scalar.decimal(value.value().scale());
            }
            return literal.isNull() ? Scalar.UNKNOWN : null;
        }
    }

    /** A typed NULL stays neutral until a non-null value proves the column's family and decimal scale. */
    private record Scalar(Class<? extends ColumnValue> kind, int scale) {
        private static final Scalar INTEGER = new Scalar(ColumnValue.LongValue.class, 0);
        private static final Scalar BOOLEAN = new Scalar(ColumnValue.BooleanValue.class, 0);
        private static final Scalar TEXT = new Scalar(ColumnValue.StringValue.class, 0);
        private static final Scalar UNKNOWN = new Scalar(ColumnValue.NullValue.class, 0);

        private static Scalar decimal(int scale) { return new Scalar(ColumnValue.DecimalValue.class, scale); }

        private static Scalar from(ColumnValue value) {
            if (value instanceof ColumnValue.LongValue || value instanceof ColumnValue.IntValue) return INTEGER;
            if (value instanceof ColumnValue.BooleanValue) return BOOLEAN;
            if (value instanceof ColumnValue.StringValue) return TEXT;
            if (value instanceof ColumnValue.DecimalValue number) return decimal(number.value().scale());
            if (value instanceof ColumnValue.NullValue) return UNKNOWN;
            throw new IllegalArgumentException("Unexpected candidate INSERT scalar type");
        }

        private boolean compatible(Scalar other) {
            return other != null && (equals(other) || equals(UNKNOWN) || other.equals(UNKNOWN));
        }

        private Scalar merge(Scalar other) {
            if (!compatible(other)) throw new IllegalArgumentException("Candidate INSERT column type changed");
            return equals(UNKNOWN) ? other : this;
        }
    }
}
