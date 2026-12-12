package org.pangrova.planner.analysis;

import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.rel2sql.RelToSqlConverter;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlCollation;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlPivot;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.dialect.CalciteSqlDialect;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.Litmus;
import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.sqlnode.AstToSqlNodeConverter;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Standard named-table PIVOT keeps aggregate semantics, axis values and output aliases. */
class PivotAstPlanningTest {
    @Test
    void pivotSourceAndAxisMatchOfficialCalciteAst() throws Exception {
        var parser = new AntlrSqlParser();
        var converter = new AstToSqlNodeConverter();
        for (String aggregates : List.of("SUM(AMOUNT)", "SUM(AMOUNT) AS TOTAL, COUNT(AMOUNT) AS N")) {
            for (String values : List.of("'Q1', 'Q2'", "'Q1' AS A, 'Q2' AS B", "'Q1' AS A, 'Q2'")) {
                String sql = "SELECT * FROM T PIVOT (" + aggregates
                        + " FOR QUARTER IN (" + values + ")) AS P";
                SqlPivot actual = pivot((SqlSelect) converter.convert(parser.parse(sql)));
                SqlPivot official = pivot((SqlSelect) SqlParser.create(sql).parseQuery());
                assertThat(actual.axisList.equalsDeep(official.axisList, Litmus.IGNORE)).isTrue();
                assertThat(actual.aggList.equalsDeep(official.aggList, Litmus.IGNORE)).isTrue();
                assertThat(actual.inList.equalsDeep(official.inList, Litmus.IGNORE)).isTrue();
            }
        }
    }

    @Test
    void roundTripRetainsAggregatesValuesAndOutputAlias() {
        var parser = new AntlrSqlParser();
        for (String aggregates : List.of("SUM(AMOUNT)", "SUM(AMOUNT) AS TOTAL, COUNT(AMOUNT) AS N")) {
            for (String values : List.of("'Q1', 'Q2'", "'Q1' AS A, 'Q2' AS B", "'Q1' AS A, 'Q2'")) {
                String sql = "SELECT * FROM T PIVOT (" + aggregates
                        + " FOR QUARTER IN (" + values + ")) AS P";
                Query original = (Query) parser.parse(sql);
                Query roundTrip = (Query) parser.parse(new AstPrinter().print(original));
                assertThat(roundTrip).isEqualTo(original);
            }
        }
    }

    @Test
    void plainPivotComputesExactSumsAndMissingValues() throws Exception {
        var plan = plan("SELECT * FROM T PIVOT (SUM(AMOUNT) FOR QUARTER IN ('Q1', 'Q2'))");
        assertRows(plan, List.of("ID", "'Q1'", "'Q2'"), List.of("1", "15", "20"),
                Arrays.asList("2", null, "30"), Arrays.asList("3", null, null));
    }

    @Test
    void aliasesAndMultipleAggregatesPreserveExactFieldOrderAndEmptyCounts() throws Exception {
        var plan = plan("SELECT * FROM T PIVOT (SUM(AMOUNT) AS TOTAL, COUNT(AMOUNT) AS N "
                + "FOR QUARTER IN ('Q1' AS A, 'Q2' AS B)) AS P");
        assertRows(plan, List.of("ID", "A_TOTAL", "A_N", "B_TOTAL", "B_N"),
                List.of("1", "15", "2", "20", "1"),
                Arrays.asList("2", null, "0", "30", "1"),
                Arrays.asList("3", null, "0", null, "0"));
        var projected = plan("SELECT ID, A, B FROM T PIVOT (SUM(AMOUNT) "
                + "FOR QUARTER IN ('Q1' AS A, 'Q2' AS B)) AS P");
        assertRows(projected, List.of("ID", "A", "B"), List.of("1", "15", "20"),
                Arrays.asList("2", null, "30"), Arrays.asList("3", null, null));
        var mixed = plan("SELECT * FROM T PIVOT (SUM(AMOUNT) FOR QUARTER IN ('Q1' AS A, 'Q2'))");
        assertRows(mixed, List.of("ID", "A", "'Q2'"), List.of("1", "15", "20"),
                Arrays.asList("2", null, "30"), Arrays.asList("3", null, null));
    }

    private static SqlPivot pivot(SqlSelect select) {
        var from = select.getFrom();
        assertThat(from.getKind()).isEqualTo(SqlKind.AS);
        return ((SqlCall) from).operand(0);
    }

    private static PlanResult plan(String sql) {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add("T", new SalesTable());
        return new PangrovaPlanner(schema).plan(sql);
    }

    @SafeVarargs
    private static void assertRows(PlanResult resultPlan, List<String> names, List<String>... expected)
            throws Exception {
        assertThat(resultPlan.preOptimizationColumnNames()).containsExactlyElementsOf(names);
        RelNode plan = resultPlan.plan();
        var dialect = CalciteSqlDialect.DEFAULT;
        // The plan must convert back to dialect SQL.
        new RelToSqlConverter(dialect).visitRoot(plan).asStatement().toSqlString(dialect).getSql();
        // Evaluate the same logical nodes with Calcite's reference interpreter. The
        // reference cluster carries no Pangrova distribution or Native costs but must
        // share the PlannerTypeSystem: aggregate calls carry planner-derived types
        // (SUM of an integer is BIGINT here), and Calcite 1.42 re-infers and rejects
        // a mismatching call at construction.
        var cluster = org.apache.calcite.tools.RelBuilder.create(
                org.apache.calcite.tools.Frameworks.newConfigBuilder()
                        .typeSystem(org.pangrova.planner.type.PlannerTypeSystem.INSTANCE).build())
                .getCluster();
        RelNode reference = referencePlan(plan, cluster);
        List<List<String>> rows = new ArrayList<>();
        try (var statement = org.apache.calcite.tools.RelRunners.run(reference);
                var result = statement.executeQuery()) {
            while (result.next()) {
                List<String> row = new ArrayList<>();
                for (int i = 1; i <= result.getMetaData().getColumnCount(); i++) {
                    row.add(result.getString(i));
                }
                rows.add(row);
            }
        }
        assertThat(rows).containsExactlyInAnyOrder(expected);
        var converted = new SubstraitConverter().convert(plan, resultPlan.preOptimizationColumnNames());
        var wire = io.substrait.proto.Plan.parseFrom(new SubstraitPlanSerializer().serialize(converted));
        assertThat(wire.getRelations(0).getRoot().getNamesList()).containsExactlyElementsOf(names);
    }

    /** Rebuilds the plan in the reference cluster, replacing the table scan with its rows. */
    private static RelNode referencePlan(RelNode node, org.apache.calcite.plan.RelOptCluster cluster) {
        if (node instanceof org.apache.calcite.rel.core.TableScan) {
            return salesValues(node.getRowType(), cluster);
        }
        if (node instanceof org.apache.calcite.rel.logical.LogicalValues values) {
            return org.apache.calcite.rel.logical.LogicalValues.create(cluster,
                    values.getRowType(), values.getTuples());
        }
        assertThat(node.getInputs()).hasSize(1);
        RelNode input = referencePlan(node.getInput(0), cluster);
        if (node instanceof org.apache.calcite.rel.logical.LogicalProject project) {
            return org.apache.calcite.rel.logical.LogicalProject.create(input, project.getHints(),
                    project.getProjects(), project.getRowType(), project.getVariablesSet());
        }
        if (node instanceof org.apache.calcite.rel.logical.LogicalFilter filter) {
            return org.apache.calcite.rel.logical.LogicalFilter.create(input, filter.getCondition());
        }
        if (node instanceof org.apache.calcite.rel.logical.LogicalAggregate aggregate) {
            return org.apache.calcite.rel.logical.LogicalAggregate.create(input, aggregate.getHints(),
                    aggregate.getGroupSet(), aggregate.getGroupSets(), aggregate.getAggCallList());
        }
        if (node instanceof org.apache.calcite.rel.logical.LogicalSort sort) {
            return org.apache.calcite.rel.logical.LogicalSort.create(input, sort.getCollation(),
                    sort.offset, sort.fetch);
        }
        throw new AssertionError("Unsupported test relation " + node.getRelTypeName());
    }

    /** The canonical fixture rows as a Values leaf typed like the scanned table. */
    private static RelNode salesValues(RelDataType rowType,
            org.apache.calcite.plan.RelOptCluster cluster) {
        var rex = cluster.getRexBuilder();
        var tuples = new ArrayList<com.google.common.collect.ImmutableList<org.apache.calcite.rex.RexLiteral>>();
        for (Object[] row : SalesTable.ROWS) {
            var literals = new ArrayList<org.apache.calcite.rex.RexLiteral>(row.length);
            for (int index = 0; index < row.length; index++) {
                var type = rowType.getFieldList().get(index).getType();
                org.apache.calcite.rex.RexNode literal = row[index] == null
                        ? rex.makeNullLiteral(type) : rex.makeLiteral(row[index], type, false);
                literals.add((org.apache.calcite.rex.RexLiteral) literal);
            }
            tuples.add(com.google.common.collect.ImmutableList.copyOf(literals));
        }
        return org.apache.calcite.rel.logical.LogicalValues.create(
                cluster, rowType, com.google.common.collect.ImmutableList.copyOf(tuples));
    }

    private static final class SalesTable extends AbstractTable implements ScannableTable {
        /** Canonical fixture rows shared by the scan and the reference interpreter. */
        static final Object[][] ROWS = {
                {1, "Q1", 10}, {1, "Q1", 5}, {1, "Q2", 20}, {2, "Q2", 30}, {3, "Q1", null}};

        @Override
        public RelDataType getRowType(RelDataTypeFactory types) {
            var quarter = types.createTypeWithCharsetAndCollation(types.createSqlType(SqlTypeName.VARCHAR, 2),
                    StandardCharsets.UTF_8, new SqlCollation(SqlCollation.Coercibility.IMPLICIT,
                            SqlCollation.IMPLICIT.getLocale(), StandardCharsets.UTF_8, "primary"));
            return types.builder().add("ID", SqlTypeName.INTEGER).add("QUARTER", quarter)
                    .add("AMOUNT", SqlTypeName.INTEGER).nullable(true).build();
        }

        @Override
        public Enumerable<Object[]> scan(DataContext context) {
            return Linq4j.asEnumerable(ROWS);
        }
    }
}
