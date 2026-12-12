package org.pangrova.parser.api.ast.expression;

import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.type.DataTypeSpec;
import org.pangrova.parser.api.enums.ExpressionType;

/**
 * CAST(expression AS dataType) expression node. The target is the same structured declaration a column
 * definition writes, so a cast cannot drift away from the type grammar the schema uses.
 */
public record CastExpression(Expression operand, DataTypeSpec targetType) implements Expression {

    @Override
    public ExpressionType type() {
        return ExpressionType.CAST;
    }
}
