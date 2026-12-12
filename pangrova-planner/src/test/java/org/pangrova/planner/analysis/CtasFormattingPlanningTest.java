package org.pangrova.planner.analysis;

import org.apache.calcite.rel.rel2sql.RelToSqlConverter;
import org.apache.calcite.sql.dialect.CalciteSqlDialect;
import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.statement.CreateTableAsSelectStatement;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;

import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** The actual CTAS inner-query compiler sees exactly the same plan after full statement formatting. */
class CtasFormattingPlanningTest {
    @Test
    void declaredTargetAndComputedCollectionProjectionAreStable() throws Exception {
        assertSamePlan("CREATE TABLE IF NOT EXISTS lake.ml.\"prepared samples\" AS "
                        + "SELECT id, ARRAY[id * 10,id * 20][slot] AS reading "
                        + "FROM (VALUES (1,2),(2,1)) AS t(id,slot) ORDER BY id",
                List.of("id", "reading"), List.of(List.of("1", "20"), List.of("2", "20")));
    }

    @Test
    void completeSetQueryPreservesItsCombinedRowsAndPagination() throws Exception {
        assertSamePlan("CREATE TABLE merged AS "
                        + "SELECT id FROM (VALUES (1),(2)) AS t(id) "
                        + "UNION ALL SELECT id FROM (VALUES (3),(4)) AS s(id) "
                        + "ORDER BY id DESC LIMIT 2",
                List.of("id"), List.of(List.of("4"), List.of("3")));
    }

    private static void assertSamePlan(String sql, List<String> names, List<List<String>> expected) throws Exception {
        var parser = new AntlrSqlParser();
        var printer = new AstPrinter();
        var planner = new PangrovaPlanner();
        var original = (CreateTableAsSelectStatement) parser.parse(sql);
        // CtasTask compiles the canonical inner query to derive the declared output schema.
        var inner = planner.plan(printer.print(original.query()));
        assertThat(referenceRows(inner)).containsExactlyElementsOf(expected);
        var restored = (CreateTableAsSelectStatement) parser.parse(printer.print(original));
        assertThat(restored).isEqualTo(original);
        var roundTrip = planner.plan(printer.print(restored.query()));
        assertThat(roundTrip.preOptimizationColumnNames()).containsExactlyElementsOf(names);
        assertThat(wire(roundTrip)).isEqualTo(wire(inner));
        assertThat(referenceRows(roundTrip)).containsExactlyElementsOf(expected);
    }

    private static io.substrait.proto.Plan wire(PlanResult result) throws Exception {
        var converted = new SubstraitConverter().convert(result.plan(), result.preOptimizationColumnNames());
        return io.substrait.proto.Plan.parseFrom(new SubstraitPlanSerializer().serialize(converted));
    }

    private static List<List<String>> referenceRows(PlanResult plan) throws Exception {
        var dialect = CalciteSqlDialect.DEFAULT;
        String sql = new RelToSqlConverter(dialect).visitRoot(plan.plan()).asStatement().toSqlString(dialect).getSql();
        var rows = new ArrayList<List<String>>();
        try (var connection = DriverManager.getConnection("jdbc:calcite:");
                var statement = connection.createStatement();
                var result = statement.executeQuery(sql)) {
            while (result.next()) {
                var row = new ArrayList<String>();
                for (int index = 1; index <= result.getMetaData().getColumnCount(); index++) {
                    row.add(result.getString(index));
                }
                rows.add(row);
            }
        }
        return rows;
    }
}
