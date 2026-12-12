package org.pangrova.planner.substrait;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelVisitor;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.TimestampString;
import org.junit.jupiter.api.Test;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.PlanResult;

import io.substrait.expression.ExpressionCreator;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The documented {@code TIMESTAMP WITH TIME ZONE} literal plans into a zoned timestamp whose value is
 * the declared instant, independent of the JVM time zone, and reaches Substrait as epoch units at the
 * declared precision rather than a session-shifted wall clock.
 */
class ZonedTimestampLiteralPlanningTest {
    private static final String SEED = " FROM (VALUES (1)) AS seed(id)";

    @Test
    void zonedLiteralPlansAsATimestampWithLocalTimeZone() {
        assertInstant("2024-01-15 10:30:00+08:00", "2024-01-15 02:30:00.000000", 1_705_285_800_000_000L);
    }

    @Test
    void microsecondFractionSurvivesPlanning() {
        assertInstant("2024-01-15 10:30:00.123456+05:30", "2024-01-15 05:00:00.123456", 1_705_294_800_123_456L);
    }

    @Test
    void jvmTimeZoneCannotShiftTheDeclaredOffset() {
        TimeZone previous = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            assertInstant("2024-01-15 10:30:00+08:00", "2024-01-15 02:30:00.000000", 1_705_285_800_000_000L);
        } finally {
            TimeZone.setDefault(previous);
        }
    }

    private static void assertInstant(String text, String utcWallClock, long epochMicros) {
        PlanResult plan = new PangrovaPlanner().plan(
                "SELECT TIMESTAMP WITH TIME ZONE '" + text + "' AS ts_tz" + SEED);
        assertThat(plan.plan().getRowType().getFieldList().get(0).getType().getSqlTypeName())
                .isEqualTo(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
        List<RexLiteral> literals = zonedLiterals(plan.plan());
        assertThat(literals).as("zoned timestamp literal in %s", plan.plan().explain()).hasSize(1);
        RexLiteral literal = literals.get(0);
        assertThat(literal.getValueAs(TimestampString.class).toString(6)).isEqualTo(utcWallClock);
        int precision = literal.getType().getPrecision();
        assertThat(precision).isBetween(0, 6);
        long scaled = BigDecimal.valueOf(epochMicros).movePointLeft(6)
                .scaleByPowerOfTen(precision).longValueExact();
        assertThat(new LiteralConverter(new TypeMapper()).convert(literal))
                .isEqualTo(ExpressionCreator.precisionTimestampTZ(
                        literal.getType().isNullable(), scaled, precision));
    }

    private static List<RexLiteral> zonedLiterals(RelNode root) {
        var found = new ArrayList<RexLiteral>();
        new RelVisitor() {
            @Override
            public void visit(RelNode node, int ordinal, RelNode parent) {
                if (node instanceof Project project) {
                    project.getProjects().forEach(expression -> collect(expression, found));
                }
                if (node instanceof Values values) {
                    values.getTuples().forEach(tuple -> tuple.forEach(found::add));
                }
                super.visit(node, ordinal, parent);
            }
        }.go(root);
        return found.stream()
                .filter(literal -> literal.getTypeName() == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE)
                .toList();
    }

    private static void collect(RexNode expression, List<RexLiteral> found) {
        if (expression instanceof RexLiteral literal) {
            found.add(literal);
        } else if (expression instanceof RexCall call) {
            call.getOperands().forEach(operand -> collect(operand, found));
        }
    }
}
