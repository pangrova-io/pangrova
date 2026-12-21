package org.pangrova.planner.analysis;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.util.Litmus;
import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.CubeGroupBy;
import org.pangrova.parser.api.ast.GroupByExpression;
import org.pangrova.parser.api.ast.GroupByItem;
import org.pangrova.parser.api.ast.GroupingSets;
import org.pangrova.parser.api.ast.RollupGroupBy;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.sqlnode.AstToSqlNodeConverter;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual SQL parsing, AST round trip and relational grouping semantics. */
class GroupByAstPlanningTest {
    @Test
    void completeGroupingHierarchyRetainsCalciteGroupingSets() {
        var parser = new AntlrSqlParser();
        var planner = planner();
        assertGrouping(parser, planner, "A, B", "A, B", GroupByExpression.class, "A,B");
        assertGrouping(parser, planner, "A, B", "CUBE(A, B)", CubeGroupBy.class, "", "A", "B", "A,B");
        assertGrouping(parser, planner, "A, B", "ROLLUP(A, B)", RollupGroupBy.class, "", "A", "A,B");
        assertGrouping(parser, planner, "A, B", "GROUPING SETS ((A), (B), ())", GroupingSets.class, "", "A", "B");
    }

    @Test
    void explicitSetsKeepExactMembersInsteadOfGuessingCubeOrRollup() throws Exception {
        var parser = new AntlrSqlParser();
        var planner = planner();
        assertGrouping(parser, planner, "A, B", "GROUPING SETS ((A,B),(A),())",
                GroupingSets.class, "", "A", "A,B");
        assertGrouping(parser, planner, "A, B", "GROUPING SETS ((A,B),(B),())",
                GroupingSets.class, "", "B", "A,B");
        assertGrouping(parser, planner, "A, B, C", "GROUPING SETS ((A,B),(A),(C),())",
                GroupingSets.class, "", "A", "C", "A,B");
        for (String grouping : List.of("GROUPING SETS ((A),(B),())", "GROUPING SETS ((A,B),(B),())",
                "GROUPING SETS ((A,B),(A),(C),())")) {
            String sql = "SELECT COUNT(*) FROM T GROUP BY " + grouping;
            SqlSelect official = (SqlSelect) SqlParser.create(sql).parseQuery();
            SqlSelect actual = (SqlSelect) new AstToSqlNodeConverter().convert(parser.parse(sql));
            assertThat(actual.getGroup().get(0).getKind()).isEqualTo(SqlKind.GROUPING_SETS);
            assertThat(actual.getGroup().equalsDeep(official.getGroup(), Litmus.IGNORE)).isTrue();
        }
    }

    private static void assertGrouping(AntlrSqlParser parser, PangrovaPlanner planner, String select, String grouping,
            Class<? extends GroupByItem> expected, String... expectedSets) {
        String sql = "SELECT " + select + ", COUNT(*) FROM T GROUP BY " + grouping;
        Query query = (Query) parser.parse(sql);
        assertThat(query.groupBy()).isNotEmpty().allSatisfy(item -> assertThat(item).isInstanceOf(expected));
        String printed = new AstPrinter().print(query);
        assertThat(((Query) parser.parse(printed)).groupBy()).containsExactlyElementsOf(query.groupBy());
        for (String statement : List.of(sql, printed)) {
            Aggregate aggregate = findAggregate(planner.plan(statement).plan());
            assertThat(aggregate).isNotNull();
            List<String> fields = aggregate.getInput().getRowType().getFieldNames();
            List<String> sets = aggregate.getGroupSets().stream().map(set ->
                    String.join(",", set.asList().stream().map(fields::get).sorted().toList())).toList();
            assertThat(sets).containsExactlyInAnyOrder(expectedSets);
        }
    }

    private static Aggregate findAggregate(RelNode node) {
        if (node instanceof Aggregate aggregate) {
            return aggregate;
        }
        for (RelNode input : node.getInputs()) {
            Aggregate found = findAggregate(input);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static PangrovaPlanner planner() {
        CalciteSchema root = CalciteSchema.createRootSchema(false);
        root.add("T", new AbstractTable() {
            @Override
            public RelDataType getRowType(RelDataTypeFactory types) {
                return types.builder().add("A", SqlTypeName.INTEGER).add("B", SqlTypeName.INTEGER)
                        .add("C", SqlTypeName.INTEGER).build();
            }
        });
        return new PangrovaPlanner(root);
    }
}
