package org.pangrova.planner.substrait;

import io.substrait.expression.Expression;
import io.substrait.expression.FieldReference;
import io.substrait.expression.ImmutableExpression;
import io.substrait.type.Type;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that {@link ExpressionConverter} wires {@link FunctionNullabilityRegistry}
 * to produce correct output nullability on Substrait function invocations.
 */
class ExpressionConverterNullabilityTest {

    private ExpressionConverter converter;
    private RexBuilder rexBuilder;
    private RelDataTypeFactory typeFactory;

    @BeforeEach
    void setUp() {
        typeFactory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
        rexBuilder = new RexBuilder(typeFactory);
        TypeMapper typeMapper = new TypeMapper();
        FunctionMapper functionMapper = new FunctionMapper();
        LiteralConverter literalConverter = new LiteralConverter(typeMapper);
        WindowFunctionConverter windowConverter = new WindowFunctionConverter(
                typeMapper, functionMapper, literalConverter, rexBuilder);
        converter = new ExpressionConverter(
                typeMapper, functionMapper, windowConverter, rexBuilder,
                literalConverter, ignored -> {});
    }

    @Test
    void nestedAccessKeepsTheComputedRowInsteadOfReadingAnUnrelatedInput() {
        var child = typeFactory.builder().add("score", SqlTypeName.BIGINT).build();
        var row = typeFactory.builder().add("name", SqlTypeName.VARCHAR).add("payload", child).build();
        var flag = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.BOOLEAN), 0);
        var computed = rexBuilder.makeCall(SqlStdOperatorTable.CASE, flag,
                rexBuilder.makeInputRef(row, 2), rexBuilder.makeInputRef(row, 3));
        var payload = rexBuilder.makeFieldAccess(computed, 1);
        var score = (FieldReference) converter.convert(rexBuilder.makeFieldAccess(payload, 0));

        assertThat(score.inputExpression()).contains(converter.convert(computed));
        assertThat(score.segments()).containsExactly(
                FieldReference.StructField.of(0), FieldReference.StructField.of(1));
    }

    @Test
    void bigintIntegerComparisonUsesExactBigintArguments() {
        RelDataType nullableBigint = typeFactory.createTypeWithNullability(
                typeFactory.createSqlType(SqlTypeName.BIGINT), true);
        RexNode call = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
                rexBuilder.makeInputRef(nullableBigint, 0),
                rexBuilder.makeExactLiteral(java.math.BigDecimal.ZERO));

        var result = (Expression.ScalarFunctionInvocation) converter.convert(call);
        var bigintType = new TypeMapper().map(typeFactory.createSqlType(SqlTypeName.BIGINT));
        assertThat(result.arguments()).hasSize(2);
        assertThat(((Expression) result.arguments().get(0)).getType().getClass())
                .isEqualTo(bigintType.getClass());
        assertThat(((Expression) result.arguments().get(1)).getType().getClass())
                .isEqualTo(bigintType.getClass());
    }

    @Test
    void isTrueOfNullablePredicateKeepsNonNullTruthTable() {
        RelDataType nullableBoolean = typeFactory.createTypeWithNullability(
                typeFactory.createSqlType(SqlTypeName.BOOLEAN), true);
        RexNode call = rexBuilder.makeCall(SqlStdOperatorTable.IS_TRUE,
                rexBuilder.makeInputRef(nullableBoolean, 0));

        Expression result = converter.convert(call);

        assertThat(result.getType().nullable()).isFalse();
    }

    @Test
    void mixedIntegerDoubleArithmeticMaterializesSqlNumericPromotion() {
        RelDataType nullableDouble = typeFactory.createTypeWithNullability(
                typeFactory.createSqlType(SqlTypeName.DOUBLE), true);
        RexNode call = rexBuilder.makeCall(SqlStdOperatorTable.MINUS,
                rexBuilder.makeExactLiteral(java.math.BigDecimal.ONE),
                rexBuilder.makeInputRef(nullableDouble, 0));

        var result = (Expression.ScalarFunctionInvocation) converter.convert(call);
        var doubleType = new TypeMapper().map(typeFactory.createSqlType(SqlTypeName.DOUBLE));
        assertThat(result.declaration().name()).isEqualTo("subtract");
        assertThat(result.arguments()).hasSize(2);
        assertThat(((Expression) result.arguments().get(0)).getType().getClass())
                .isEqualTo(doubleType.getClass());
        assertThat(((Expression) result.arguments().get(1)).getType().getClass())
                .isEqualTo(doubleType.getClass());
    }

    @Test
    void isNullProducesNonNullableOutput() {
        RelDataType nullableInt = typeFactory.createTypeWithNullability(
                typeFactory.createSqlType(SqlTypeName.INTEGER), true);
        RexNode inputRef = rexBuilder.makeInputRef(nullableInt, 0);
        RexNode isNullCall = rexBuilder.makeCall(SqlStdOperatorTable.IS_NULL, inputRef);

        Expression result = converter.convert(isNullCall);

        assertThat(result).isInstanceOf(ImmutableExpression.ScalarFunctionInvocation.class);
        Type outputType = ((ImmutableExpression.ScalarFunctionInvocation) result).outputType();
        assertThat(outputType.nullable()).isFalse();
    }

    @Test
    void nullSafeEqualityUsesCanonicalDeclaredIntermediateReference() {
        RelDataType nullableInt = typeFactory.createTypeWithNullability(
                typeFactory.createSqlType(SqlTypeName.INTEGER), true);
        RexNode call = rexBuilder.makeCall(SqlStdOperatorTable.IS_NOT_DISTINCT_FROM,
                rexBuilder.makeInputRef(nullableInt, 0), rexBuilder.makeInputRef(nullableInt, 1));
        var result = (Expression.ScalarFunctionInvocation) converter.convert(call);
        assertThat(result.declaration().name()).isEqualTo("not");
        assertThat(result.outputType().nullable()).isFalse();
        var distinct = (Expression.ScalarFunctionInvocation) result.arguments().get(0);
        assertThat(distinct.declaration().name()).isEqualTo("is_distinct_from");
        assertThat(distinct.declaration().urn()).isEqualTo("extension:io.substrait:functions_comparison");
        assertThat(distinct.outputType()).isEqualTo(result.outputType());
        assertThat(distinct.arguments()).hasSize(2);
    }

    @Test
    void isNotNullUsesTheSameDeclaredProgramAndPreservesInput() {
        RelDataType nullableInt = typeFactory.createTypeWithNullability(
                typeFactory.createSqlType(SqlTypeName.INTEGER), true);
        var result = (Expression.ScalarFunctionInvocation) converter.convert(rexBuilder.makeCall(
                SqlStdOperatorTable.IS_NOT_NULL, rexBuilder.makeInputRef(nullableInt, 0)));
        assertThat(result.declaration().name()).isEqualTo("not");
        var isNull = (Expression.ScalarFunctionInvocation) result.arguments().get(0);
        assertThat(isNull.declaration().name()).isEqualTo("is_null");
        assertThat(isNull.outputType().nullable()).isFalse();
        assertThat(((Expression) isNull.arguments().get(0)).getType().nullable()).isTrue();
    }

    @Test
    void isNotNullProducesNonNullableOutput() {
        RelDataType nullableVarchar = typeFactory.createTypeWithNullability(
                typeFactory.createSqlType(SqlTypeName.VARCHAR, 100), true);
        RexNode inputRef = rexBuilder.makeInputRef(nullableVarchar, 0);
        RexNode isNotNullCall = rexBuilder.makeCall(SqlStdOperatorTable.IS_NOT_NULL, inputRef);

        Expression result = converter.convert(isNotNullCall);

        assertThat(result).isInstanceOf(ImmutableExpression.ScalarFunctionInvocation.class);
        Type outputType = ((ImmutableExpression.ScalarFunctionInvocation) result).outputType();
        assertThat(outputType.nullable()).isFalse();
    }

    @Test
    void addWithNonNullableArgsProducesNonNullableOutput() {
        RelDataType requiredInt = typeFactory.createTypeWithNullability(
                typeFactory.createSqlType(SqlTypeName.INTEGER), false);
        RexNode left = rexBuilder.makeInputRef(requiredInt, 0);
        RexNode right = rexBuilder.makeInputRef(requiredInt, 1);
        RexNode addCall = rexBuilder.makeCall(SqlStdOperatorTable.PLUS, left, right);

        Expression result = converter.convert(addCall);

        assertThat(result).isInstanceOf(ImmutableExpression.ScalarFunctionInvocation.class);
        Type outputType = ((ImmutableExpression.ScalarFunctionInvocation) result).outputType();
        assertThat(outputType.nullable()).isFalse();
    }

    @Test
    void addWithNullableArgProducesNullableOutput() {
        RelDataType nullableInt = typeFactory.createTypeWithNullability(
                typeFactory.createSqlType(SqlTypeName.INTEGER), true);
        RelDataType requiredInt = typeFactory.createTypeWithNullability(
                typeFactory.createSqlType(SqlTypeName.INTEGER), false);
        RexNode left = rexBuilder.makeInputRef(nullableInt, 0);
        RexNode right = rexBuilder.makeInputRef(requiredInt, 1);
        RexNode addCall = rexBuilder.makeCall(SqlStdOperatorTable.PLUS, left, right);

        Expression result = converter.convert(addCall);

        assertThat(result).isInstanceOf(ImmutableExpression.ScalarFunctionInvocation.class);
        Type outputType = ((ImmutableExpression.ScalarFunctionInvocation) result).outputType();
        assertThat(outputType.nullable()).isTrue();
    }
}
