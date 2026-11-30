package org.pangrova.coordinator.query.statement;

import org.pangrova.connector.api.clustering.ClusteringMaintenance.LiteralKind;
import org.pangrova.connector.api.clustering.ClusteringMaintenance.PartitionTerm;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.ast.expression.BinaryExpression;
import org.pangrova.parser.api.ast.expression.IsNullExpression;
import org.pangrova.parser.api.ast.expression.UnaryMinusExpression;
import org.pangrova.parser.api.enums.BinaryExpressionOperator;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/** Extract only exact equality conjuncts, never a partial predicate or an unfiltered fallback. */
final class ReclusterPartitionTerms {
    private static final int MAX_TERMS = 32;

    private ReclusterPartitionTerms() {}

    static List<PartitionTerm> from(Expression predicate) {
        var pending = new ArrayDeque<Expression>();
        var columns = new HashSet<String>();
        var terms = new ArrayList<PartitionTerm>();
        pending.push(predicate);
        while (!pending.isEmpty()) {
            Expression node = pending.pop();
            if (node instanceof BinaryExpression binary && binary.operator() == BinaryExpressionOperator.AND) {
                pending.push(binary.right());
                pending.push(binary.left());
            } else {
                var term = term(node);
                if (!columns.add(term.column())) throw unsupported();
                terms.add(term);
            }
            if (terms.size() + pending.size() > MAX_TERMS) throw unsupported();
        }
        return List.copyOf(terms);
    }

    private static PartitionTerm term(Expression node) {
        if (node instanceof IsNullExpression n && !n.negated()) {
            return new PartitionTerm(column(n.operand()), LiteralKind.NULL, "");
        }
        if (!(node instanceof BinaryExpression b) || b.operator() != BinaryExpressionOperator.EQUAL) {
            throw unsupported();
        }
        boolean reversed = b.right() instanceof Identifier;
        String name = column(reversed ? b.right() : b.left());
        Expression value = reversed ? b.left() : b.right();
        return literal(name, value);
    }

    private static PartitionTerm literal(String name, Expression value) {
        boolean minus = value instanceof UnaryMinusExpression;
        if (minus) value = ((UnaryMinusExpression) value).operand();
        if (!(value instanceof Literal literal)) throw unsupported();
        var v = literal.value();
        if (v instanceof LiteralValue.IntegerValue i) {
            long signed = minus ? Math.negateExact(i.value()) : i.value();
            return new PartitionTerm(name, LiteralKind.INTEGER, Long.toString(signed));
        }
        if (v instanceof LiteralValue.DecimalValue d) {
            var signed = minus ? d.value().negate() : d.value();
            return new PartitionTerm(name, LiteralKind.DECIMAL, signed.toPlainString());
        }
        if (minus) throw unsupported();
        if (v instanceof LiteralValue.StringValue t) {
            return new PartitionTerm(name, LiteralKind.STRING, t.value());
        }
        if (v instanceof LiteralValue.BooleanValue t) {
            return new PartitionTerm(name, LiteralKind.BOOLEAN, Boolean.toString(t.value()));
        }
        if (v instanceof LiteralValue.DateValue t) {
            return new PartitionTerm(name, LiteralKind.DATE, t.value());
        }
        if (v instanceof LiteralValue.UuidValue t) {
            return new PartitionTerm(name, LiteralKind.UUID, t.value().toString());
        }
        throw unsupported();
    }

    private static String column(Expression expression) {
        if (expression instanceof Identifier id && id.parts().size() == 1) return id.parts().get(0);
        throw unsupported();
    }

    private static IllegalArgumentException unsupported() {
        return new IllegalArgumentException(
                "RECLUSTER WHERE requires distinct identity partition columns with typed equality or IS NULL");
    }
}
