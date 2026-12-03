package org.pangrova.coordinator.query.statement;

import org.pangrova.connector.api.enums.PartitionLiteralKind;
import org.pangrova.connector.api.clustering.ClusteringMaintenance.PartitionTerm;
import org.pangrova.connector.api.enums.PartitionPredicateOperator;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.ast.expression.BinaryExpression;
import org.pangrova.parser.api.ast.expression.BetweenExpression;
import org.pangrova.parser.api.ast.expression.IsNullExpression;
import org.pangrova.parser.api.ast.expression.UnaryMinusExpression;
import org.pangrova.parser.api.enums.BinaryExpressionOperator;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

/** Extract exact conjunctive partition constraints, never a partial predicate or an unfiltered fallback. */
final class ReclusterPartitionTerms {
    private static final int MAX_TERMS = 32;

    private ReclusterPartitionTerms() {}

    static List<PartitionTerm> from(Expression predicate) {
        var pending = new ArrayDeque<Expression>();
        var terms = new ArrayList<PartitionTerm>();
        pending.push(predicate);
        while (!pending.isEmpty()) {
            Expression node = pending.pop();
            if (node instanceof BinaryExpression binary && binary.operator() == BinaryExpressionOperator.AND) {
                pending.push(binary.right());
                pending.push(binary.left());
            } else if (node instanceof BetweenExpression between) {
                String name = column(between.value());
                add(terms, literal(name, between.low(), PartitionPredicateOperator.GREATER_THAN_OR_EQUAL));
                add(terms, literal(name, between.high(), PartitionPredicateOperator.LESS_THAN_OR_EQUAL));
            } else {
                add(terms, term(node));
            }
            if (terms.size() + pending.size() > MAX_TERMS) throw unsupported();
        }
        return List.copyOf(terms);
    }

    private static void add(List<PartitionTerm> terms, PartitionTerm term) {
        if (terms.stream().anyMatch(previous -> previous.column().equals(term.column())
                && !previous.operator().compatibleWith(term.operator()))) {
            throw unsupported();
        }
        terms.add(term);
    }

    private static PartitionTerm term(Expression node) {
        if (node instanceof IsNullExpression n && !n.negated()) {
            return new PartitionTerm(column(n.operand()), PartitionLiteralKind.NULL, "");
        }
        if (!(node instanceof BinaryExpression b)) throw unsupported();
        boolean reversed = b.right() instanceof Identifier;
        var operator = operator(b.operator(), reversed);
        String name = column(reversed ? b.right() : b.left());
        Expression value = reversed ? b.left() : b.right();
        return literal(name, value, operator);
    }

    private static PartitionPredicateOperator operator(BinaryExpressionOperator operator, boolean reversed) {
        return switch (operator) {
            case EQUAL -> PartitionPredicateOperator.EQUAL;
            case GREATER_THAN -> reversed ? PartitionPredicateOperator.LESS_THAN
                : PartitionPredicateOperator.GREATER_THAN;
            case GREATER_THAN_OR_EQUAL -> reversed
                    ? PartitionPredicateOperator.LESS_THAN_OR_EQUAL : PartitionPredicateOperator.GREATER_THAN_OR_EQUAL;
            case LESS_THAN -> reversed ? PartitionPredicateOperator.GREATER_THAN : PartitionPredicateOperator.LESS_THAN;
            case LESS_THAN_OR_EQUAL -> reversed
                    ? PartitionPredicateOperator.GREATER_THAN_OR_EQUAL : PartitionPredicateOperator.LESS_THAN_OR_EQUAL;
            default -> throw unsupported();
        };
    }

    private static PartitionTerm literal(String name, Expression value, PartitionPredicateOperator operator) {
        boolean minus = value instanceof UnaryMinusExpression;
        if (minus) value = ((UnaryMinusExpression) value).operand();
        if (!(value instanceof Literal literal)) throw unsupported();
        var v = literal.value();
        if (v instanceof LiteralValue.IntegerValue i) {
            long signed = minus ? Math.negateExact(i.value()) : i.value();
            return new PartitionTerm(name, PartitionLiteralKind.INTEGER, Long.toString(signed), operator);
        }
        if (v instanceof LiteralValue.DecimalValue d) {
            var signed = minus ? d.value().negate() : d.value();
            return new PartitionTerm(name, PartitionLiteralKind.DECIMAL, signed.toPlainString(), operator);
        }
        if (minus) throw unsupported();
        if (v instanceof LiteralValue.StringValue t) {
            return new PartitionTerm(name, PartitionLiteralKind.STRING, t.value(), operator);
        }
        if (v instanceof LiteralValue.BooleanValue t) {
            return new PartitionTerm(name, PartitionLiteralKind.BOOLEAN, Boolean.toString(t.value()), operator);
        }
        if (v instanceof LiteralValue.DateValue t) {
            return new PartitionTerm(name, PartitionLiteralKind.DATE, t.value(), operator);
        }
        if (v instanceof LiteralValue.TimestampValue t) {
            return new PartitionTerm(name, PartitionLiteralKind.TIMESTAMP, t.value(), operator);
        }
        if (v instanceof LiteralValue.UuidValue t) {
            return new PartitionTerm(name, PartitionLiteralKind.UUID, t.value().toString(), operator);
        }
        throw unsupported();
    }

    private static String column(Expression expression) {
        if (expression instanceof Identifier id && id.parts().size() == 1) return id.parts().get(0);
        throw unsupported();
    }

    private static IllegalArgumentException unsupported() {
        return new IllegalArgumentException(
                "RECLUSTER WHERE requires identity partition equality, IS NULL or one typed lower and upper bound");
    }
}
