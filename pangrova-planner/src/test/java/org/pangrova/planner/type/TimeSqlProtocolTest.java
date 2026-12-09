package org.pangrova.planner.type;

import io.substrait.proto.Plan;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.TimeString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.planner.analysis.SqlCompiler;

import static org.assertj.core.api.Assertions.assertThat;

/** Full ordinary SQL parser, validated Calcite plan and canonical Native Substrait literal. */
class TimeSqlProtocolTest {
    @ParameterizedTest
    @CsvSource({"00:00:00,0,0", "12:34:56.1,1,452961", "12:34:56.120,3,45296120",
            "00:00:00.000000,6,0", "12:34:56.000000,6,45296000000",
            "12:34:56.123456,6,45296123456", "23:59:59.123456,6,86399123456",
            "23:59:59.999999,6,86399999999"})
    void sqlTimeLiteralSurvivesActualPlannerAndWire(String text, int precision, long expected) throws Exception {
        var compiler = new SqlCompiler();
        String sql = "SELECT TIME '" + text + "' AS event_time";
        var planned = compiler.compileToResult(sql).plan();
        var type = planned.getRowType().getFieldList().get(0).getType();
        assertThat(type.getSqlTypeName()).isEqualTo(SqlTypeName.TIME);
        assertThat(type.getPrecision()).isEqualTo(precision);
        assertThat(planned).isInstanceOf(Values.class);
        var literal = ((Values) planned).getTuples().get(0).get(0).getValueAs(TimeString.class);
        assertThat(literal.toString(precision)).isEqualTo(text);

        var relation = Plan.parseFrom(compiler.compile(sql)).getRelations(0).getRoot().getInput();
        while (relation.hasProject()) relation = relation.getProject().getInput();
        assertThat(relation.hasRead()).isTrue();
        var read = relation.getRead();
        assertThat(read.getBaseSchema().getStruct().getTypes(0).getPrecisionTime().getPrecision())
                .isEqualTo(precision);
        var field = read.getVirtualTable().getExpressions(0).getFields(0).getLiteral().getPrecisionTime();
        assertThat(field.getPrecision()).isEqualTo(precision);
        assertThat(field.getValue()).isEqualTo(expected);
    }
    @Test
    void nullCastUsesDeclaredTimeDefaultPrecision() throws Exception {
        var compiler = new SqlCompiler();
        String sql = "SELECT CAST(NULL AS TIME) AS event_time";
        var type = compiler.compileToResult(sql).plan().getRowType().getFieldList().get(0).getType();
        assertThat(type.getSqlTypeName()).isEqualTo(SqlTypeName.TIME);
        assertThat(type.getPrecision()).isEqualTo(6);
        var relation = Plan.parseFrom(compiler.compile(sql)).getRelations(0).getRoot().getInput();
        while (relation.hasProject()) relation = relation.getProject().getInput();
        var field = relation.getRead().getVirtualTable().getExpressions(0).getFields(0).getLiteral();
        assertThat(field.getNull().getPrecisionTime().getPrecision()).isEqualTo(6);
    }
}
