package org.pangrova.planner.analysis;

import org.apache.calcite.rel.rel2sql.RelToSqlConverter;
import org.apache.calcite.sql.dialect.CalciteSqlDialect;
import org.junit.jupiter.api.Test;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;

import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Canonical SQL formatting preserves the existing typed collection-access execution plan. */
class SubscriptRoundTripPlanningTest {
    @Test
    void normalLiteralArrayAndMapLookupsKeepTheirValues() throws Exception {
        assertSamePlan("SELECT ARRAY[11, 22][2] AS result", List.of("result"), List.of("22"));
        assertSamePlan("SELECT MAP['host', 'localhost', 'mode', 'batch']['mode'] AS result",
                List.of("result"), List.of("batch"));
        assertSamePlan("SELECT MAP['host','localhost']['region'] AS result",
                List.of("result"), Arrays.asList((String) null));
    }

    @Test
    void nestedCollectionAndCalculatedIndexRetainTheSameTree() throws Exception {
        assertSamePlan("SELECT ARRAY[ARRAY[1,2], ARRAY[3,4]][2][1] AS result",
                List.of("result"), List.of("3"));
        assertSamePlan("SELECT MAP['row', ARRAY[11,22]]['row'][1+1] AS result",
                List.of("result"), List.of("22"));
        assertSamePlan("SELECT ARRAY[1,2][1+1] + 5 AS result", List.of("result"), List.of("7"));
    }

    @Test
    void castAndConditionalCollectionBasePreserveGrouping() throws Exception {
        assertSamePlan("SELECT (CAST(ARRAY[1,2] AS ARRAY(DOUBLE)))[2] AS result",
                List.of("result"), List.of("2.0"));
        assertSamePlan("SELECT (CASE WHEN TRUE THEN ARRAY[10,20] ELSE ARRAY[30,40] END)[2] AS result",
                List.of("result"), List.of("20"));
    }

    @Test
    void runtimeArrayAndConditionalBaseUseOriginalBoundIndexAndSource() throws Exception {
        assertSamePlan("SELECT t.id, ARRAY[id * 10,id * 20][slot] AS result "
                        + "FROM (VALUES (1,2),(2,1)) AS t(id,slot)",
                List.of("id", "result"), List.of("1", "20"), List.of("2", "20"));
        assertSamePlan("SELECT t.id, (CASE WHEN id = 1 THEN ARRAY[10,20] ELSE ARRAY[30,40] END)[slot] "
                        + "AS result FROM (VALUES (1,2),(2,1)) AS t(id,slot)",
                List.of("id", "result"), List.of("1", "20"), List.of("2", "30"));
    }

    @SafeVarargs
    private static void assertSamePlan(String sql, List<String> names, List<String>... expected) throws Exception {
        var parser = new AntlrSqlParser();
        var planner = new PangrovaPlanner();
        var original = planner.plan(sql);
        // The unformatted input is already a supported ordinary query.
        assertThat(referenceRows(original)).containsExactlyInAnyOrder(expected);
        var ast = parser.parse(sql);
        String formatted = new AstPrinter().print(ast);
        assertThat(parser.parse(formatted)).isEqualTo(ast);
        var canonical = planner.plan(formatted);
        assertThat(original.preOptimizationColumnNames()).containsExactlyElementsOf(names);
        assertThat(canonical.preOptimizationColumnNames()).containsExactlyElementsOf(names);
        var actual = wire(canonical);
        assertThat(actual).isEqualTo(wire(original));
        assertThat(actual.getRelations(0).getRoot().getNamesList()).containsExactlyElementsOf(names);
        assertThat(referenceRows(canonical)).containsExactlyInAnyOrder(expected);
    }

    private static io.substrait.proto.Plan wire(PlanResult result) throws Exception {
        var converted = new SubstraitConverter().convert(result.plan(), result.preOptimizationColumnNames());
        return io.substrait.proto.Plan.parseFrom(new SubstraitPlanSerializer().serialize(converted));
    }

    private static List<List<String>> referenceRows(PlanResult result) throws Exception {
        var dialect = CalciteSqlDialect.DEFAULT;
        String sql = new RelToSqlConverter(dialect).visitRoot(result.plan()).asStatement().toSqlString(dialect).getSql();
        // Evaluate the actual logical plan with Calcite's reference JDBC engine.
        // Production continues to use the unchanged Native execution contract.
        var rows = new ArrayList<List<String>>();
        try (var connection = DriverManager.getConnection("jdbc:calcite:");
                var statement = connection.createStatement();
                var values = statement.executeQuery(sql)) {
            while (values.next()) {
                var row = new ArrayList<String>();
                for (int index = 1; index <= values.getMetaData().getColumnCount(); index++) {
                    row.add(values.getString(index));
                }
                rows.add(row);
            }
        }
        return rows;
    }
}
