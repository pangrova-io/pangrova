package org.pangrova.planner.analysis;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.logical.LogicalWindow;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.tools.RelRunners;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.util.Litmus;
import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.sqlnode.AstToSqlNodeConverter;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.planner.type.PlannerTypeSystem;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** QUALIFY filters the original window rows without synthesizing a second window projection. */
class QualifyAstPlanningTest {
    private static final String INPUT = " FROM (VALUES (1, 'A', 100), (2, 'A', 120), "
            + "(3, 'B', 90), (4, 'B', 95), (5, 'A', 110)) AS T(ID, DEPT, AMOUNT)";
    private static final String ROW_NUMBER = "ROW_NUMBER() OVER (PARTITION BY DEPT ORDER BY AMOUNT DESC)";

    @Test
    void originalQueryTreeMatchesOfficialCalciteAst() throws Exception {
        var parser = new AntlrSqlParser();
        var converter = new AstToSqlNodeConverter();
        String sql = "SELECT ID, " + ROW_NUMBER + " AS RN" + INPUT + " QUALIFY RN = 2";
        Query ast = (Query) parser.parse(sql);
        var roundTrip = (Query) parser.parse(new AstPrinter().print(ast));
        assertThat(roundTrip).isEqualTo(ast);
        SqlSelect actual = (SqlSelect) converter.convert(ast);
        SqlSelect official = (SqlSelect) SqlParser.create(sql).parseQuery();
        assertThat(actual.getQualify()).isNotNull();
        assertThat(actual.getQualify().equalsDeep(official.getQualify(), Litmus.IGNORE)).isTrue();
        assertThat(actual.getSelectList().equalsDeep(official.getSelectList(), Litmus.IGNORE)).isTrue();
    }

    @Test
    void ordinaryWindowEvaluationFixtureProducesKnownRanks() throws Exception {
        assertRows(plan("SELECT ID, " + ROW_NUMBER + " AS RN" + INPUT),
                List.of("1", "3"), List.of("2", "1"), List.of("3", "2"), List.of("4", "1"), List.of("5", "2"));
    }

    @Test
    void qualifyPreservesOriginalRanksRatherThanRecomputingAfterFiltering() throws Exception {
        RelNode plan = plan("SELECT ID, " + ROW_NUMBER + " AS RN" + INPUT
                + " QUALIFY " + ROW_NUMBER + " = 2");
        assertRows(plan, List.of("3", "2"), List.of("5", "2"));
        assertThat(countWindows(plan)).isOne();
        assertWireNames(plan, "ID", "RN");
    }

    @Test
    void qualifyUsesSelectAliasAndNamedWindowFromTheSameScope() throws Exception {
        var named = plan("SELECT ID, ROW_NUMBER() OVER W AS RN" + INPUT
                + " QUALIFY RN = 2 WINDOW W AS (PARTITION BY DEPT ORDER BY AMOUNT DESC)");
        assertRows(named, List.of("3", "2"), List.of("5", "2"));
        assertThat(countWindows(named)).isOne();
        assertWireNames(named, "ID", "RN");
    }

    @Test
    void qualifyStarReturnsOnlyOriginalColumns() throws Exception {
        var plan = plan("SELECT *" + INPUT + " QUALIFY " + ROW_NUMBER + " = 2");
        assertThat(plan.getRowType().getFieldNames()).containsExactly("ID", "DEPT", "AMOUNT");
        assertRows(plan, List.of("3", "B", "90"), List.of("5", "A", "110"));
        assertWireNames(plan, "ID", "DEPT", "AMOUNT");
    }

    @Test
    void qualifyFiltersAfterGroupingAndBeforeDistinctAndResultClauses() throws Exception {
        var grouped = plan("SELECT DEPT, SUM(AMOUNT) AS TOTAL" + INPUT + " GROUP BY DEPT "
                + "QUALIFY RANK() OVER (ORDER BY SUM(AMOUNT) DESC) = 1");
        assertRows(grouped, List.of("A", "330"));
        assertWireNames(grouped, "DEPT", "TOTAL");
        var distinct = plan("SELECT DISTINCT DEPT" + INPUT + " QUALIFY " + ROW_NUMBER + " <= 2");
        assertRows(distinct, List.of("A"), List.of("B"));
        var limited = plan("SELECT DISTINCT DEPT" + INPUT + " QUALIFY " + ROW_NUMBER
                + " <= 2 ORDER BY DEPT LIMIT 1 OFFSET 1");
        assertRows(limited, List.of("B"));
        assertThat(limited).isInstanceOfSatisfying(LogicalSort.class, sort -> {
            assertThat(sort.getCollation().getFieldCollations()).singleElement()
                    .satisfies(field -> {
                        assertThat(field.getFieldIndex()).isZero();
                        assertThat(field.getDirection().isDescending()).isFalse();
                    });
            assertThat(sort.fetch).isNotNull();
            assertThat(sort.offset).isNotNull();
        });
        assertWireNames(limited, "DEPT");
    }

    private static RelNode plan(String sql) {
        return new PangrovaPlanner().plan(sql).plan();
    }

    @SafeVarargs
    private static void assertRows(RelNode plan, List<String>... expected) throws Exception {
        List<List<String>> rows = new ArrayList<>();
        // Execute the same logical nodes with Calcite's reference convention.
        // The reference cluster has no Pangrova distribution or Native costs, but it
        // must share the PlannerTypeSystem: aggregate calls carry planner-derived
        // types (SUM of an integer is BIGINT here), and Calcite 1.42 re-infers and
        // rejects a mismatching call at construction.
        var cluster = RelBuilder.create(Frameworks.newConfigBuilder()
                .typeSystem(PlannerTypeSystem.INSTANCE).build()).getCluster();
        var reference = referencePlan(plan, cluster);
        try (var statement = RelRunners.run(reference); var result = statement.executeQuery()) {
            while (result.next()) {
                List<String> row = new ArrayList<>();
                for (int i = 1; i <= result.getMetaData().getColumnCount(); i++) {
                    row.add(result.getString(i));
                }
                rows.add(row);
            }
        }
        assertThat(rows).containsExactlyInAnyOrder(expected);
    }

    private static RelNode referencePlan(RelNode node, RelOptCluster cluster) {
        if (node instanceof LogicalValues values) {
            return LogicalValues.create(cluster, values.getRowType(), values.getTuples());
        }
        assertThat(node.getInputs()).hasSize(1);
        RelNode input = referencePlan(node.getInput(0), cluster);
        if (node instanceof LogicalWindow window) {
            return LogicalWindow.create(cluster.traitSet(), window.getHints(), input,
                    window.constants, window.getRowType(), window.groups);
        }
        if (node instanceof LogicalProject project) {
            return LogicalProject.create(input, project.getHints(), project.getProjects(),
                    project.getRowType(), project.getVariablesSet());
        }
        if (node instanceof LogicalFilter filter) {
            return LogicalFilter.create(input, filter.getCondition());
        }
        if (node instanceof LogicalSort sort) {
            return LogicalSort.create(input, sort.getCollation(), sort.offset, sort.fetch);
        }
        if (node instanceof LogicalAggregate aggregate) {
            return LogicalAggregate.create(input, aggregate.getHints(), aggregate.getGroupSet(),
                    aggregate.getGroupSets(), aggregate.getAggCallList());
        }
        throw new AssertionError("Unsupported test relation " + node.getRelTypeName());
    }

    private static int countWindows(RelNode plan) {
        return (plan instanceof LogicalWindow ? 1 : 0)
                + plan.getInputs().stream().mapToInt(QualifyAstPlanningTest::countWindows).sum();
    }

    private static void assertWireNames(RelNode plan, String... names) throws Exception {
        var converted = new SubstraitConverter().convert(plan);
        var wire = io.substrait.proto.Plan.parseFrom(new SubstraitPlanSerializer().serialize(converted));
        assertThat(wire.getRelations(0).getRoot().getNamesList()).containsExactly(names);
    }
}
