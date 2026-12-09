package org.pangrova.planner.analysis;

import org.apache.calcite.rel.rel2sql.RelToSqlConverter;
import org.apache.calcite.sql.dialect.CalciteSqlDialect;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;

import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Both spellings use the same established DOUBLE Cast/ARRAY lowering and wire contract. */
class DoublePrecisionCastPlanningTest {
    @Test
    void scalarDoublePrecisionMatchesDouble() throws Exception {
        assertEquivalent("3.25", "DOUBLE PRECISION", "DOUBLE", 0, List.of("3.25"));
    }

    @Test
    void arrayDoublePrecisionMatchesDouble() throws Exception {
        assertEquivalent("ARRAY[1, 2]", "ARRAY(DOUBLE PRECISION)", "ARRAY(DOUBLE)", 1,
                List.of("2", "1.0", "2.0"));
    }

    @Test
    void nestedArrayDoublePrecisionMatchesDouble() throws Exception {
        assertEquivalent("ARRAY[ARRAY[1, 2]]", "ARRAY(ARRAY(DOUBLE PRECISION))", "ARRAY(ARRAY(DOUBLE))", 2,
                List.of("1", "2", "1.0", "2.0"));
    }

    @Test
    void existingScalarCastParametersKeepTheirPrecisionScaleAndValue() throws Exception {
        var planner = new PangrovaPlanner();
        var decimal = planner.plan("SELECT CAST(1.50 AS DECIMAL(7,2)) AS value");
        var decimalType = decimal.plan().getRowType().getFieldList().get(0).getType();
        assertThat(decimalType.getPrecision()).isEqualTo(7);
        assertThat(decimalType.getScale()).isEqualTo(2);
        var wireDecimal = wireType(wire(decimal));
        assertThat(wireDecimal.getDecimal().getPrecision()).isEqualTo(7);
        assertThat(wireDecimal.getDecimal().getScale()).isEqualTo(2);
        assertThat(referenceValues(decimal, 0)).containsExactly("1.50");
        var varchar = planner.plan("SELECT CAST('hello' AS VARCHAR(3)) AS value");
        var varcharType = varchar.plan().getRowType().getFieldList().get(0).getType();
        assertThat(varcharType.getPrecision()).isEqualTo(3);
        assertThat(referenceValues(varchar, 0)).containsExactly("hel");
    }

    private static void assertEquivalent(String value, String source, String canonical, int depth,
            List<String> expected) throws Exception {
        String sql = "SELECT CAST(" + value + " AS " + source + ") AS reading";
        String standard = "SELECT CAST(" + value + " AS " + canonical + ") AS reading";
        var planner = new PangrovaPlanner();
        var original = planner.plan(sql);
        var plain = planner.plan(standard);
        var parser = new AntlrSqlParser();
        var roundTrip = planner.plan(new AstPrinter().print(parser.parse(sql)));
        assertThat(original.preOptimizationColumnNames()).containsExactly("reading");
        var type = original.plan().getRowType().getFieldList().get(0).getType();
        var output = wire(original);
        var typed = wireType(output);
        for (int level = 0; level < depth; level++) {
            assertThat(type.getSqlTypeName()).isEqualTo(SqlTypeName.ARRAY);
            assertThat(typed.hasList()).isTrue();
            type = type.getComponentType();
            typed = typed.getList().getType();
        }
        assertThat(type.getSqlTypeName()).isEqualTo(SqlTypeName.DOUBLE);
        assertThat(typed.hasFp64()).isTrue();
        assertThat(output).isEqualTo(wire(plain)).isEqualTo(wire(roundTrip));
        // The same relational expression executes in the official Calcite JDBC reference engine.
        // This is not an alternative production execution path or a Native result claim.
        assertThat(referenceValues(original, depth)).containsExactlyElementsOf(expected);
    }

    private static io.substrait.proto.Plan wire(PlanResult result) throws Exception {
        var plan = new SubstraitConverter().convert(result.plan(), result.preOptimizationColumnNames());
        return io.substrait.proto.Plan.parseFrom(new SubstraitPlanSerializer().serialize(plan));
    }

    private static io.substrait.proto.Type wireType(io.substrait.proto.Plan wire) {
        return SubstraitRelationLayout.describe(wire.getRelations(0).getRoot().getInput())
                .outputSchema().getStruct().getTypes(0);
    }

    private static List<String> referenceValues(PlanResult result, int depth) throws Exception {
        var dialect = CalciteSqlDialect.DEFAULT;
        String sql = new RelToSqlConverter(dialect).visitRoot(result.plan()).asStatement().toSqlString(dialect).getSql();
        // Read arrays via standard typed indexing rather than the driver's primitive-array
        // representation. Nested Avatica Array.getArray cannot materialize this type.
        String selection = switch (depth) {
            case 0 -> null;
            case 1 -> "CARDINALITY(\"reading\"), \"reading\"[1], \"reading\"[2]";
            case 2 -> "CARDINALITY(\"reading\"), CARDINALITY(\"reading\"[1]), "
                    + "\"reading\"[1][1], \"reading\"[1][2]";
            default -> throw new AssertionError("Unexpected fixture dimension " + depth);
        };
        String referenceSql = selection == null ? sql
                : "SELECT " + selection + " FROM (" + sql + ") AS readings";
        try (var connection = DriverManager.getConnection("jdbc:calcite:");
                var statement = connection.createStatement();
                var values = statement.executeQuery(referenceSql)) {
            assertThat(values.next()).isTrue();
            var row = new ArrayList<String>();
            for (int index = 1; index <= values.getMetaData().getColumnCount(); index++) {
                row.add(values.getString(index));
            }
            assertThat(values.next()).isFalse();
            return row;
        }
    }
}
