package org.pangrova.parser.api.ast.expression;

import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.enums.ExpressionType;

/** A target-column default requested explicitly by one value of an INSERT row. */
public record DefaultValueExpression() implements Expression {
    @Override
    public ExpressionType type() {
        return ExpressionType.DEFAULT_VALUE;
    }
}
