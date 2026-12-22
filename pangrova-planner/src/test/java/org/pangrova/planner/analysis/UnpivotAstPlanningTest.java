package org.pangrova.planner.analysis;

import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteConnection;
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
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlUnpivot;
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

import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Standard named-table UNPIVOT preserves source columns, labels and null semantics. */
class UnpivotAstPlanningTest {
    @Test
    void officialCalciteConsumesDistinctColumnAndLabelTuples() throws Exception {
        var parser = new AntlrSqlParser();
        var converter = new AstToSqlNodeConverter();
        for (String mode : List.of("", " INCLUDE NULLS", " EXCLUDE NULLS")) {
            for (String sources : List.of("Q1, Q2", "Q1 AS 'first', Q2 AS 'second'", "Q1, Q2 AS 'second'")) {
                String sql = "SELECT * FROM T UNPIVOT" + mode + " (AMOUNT FOR LABEL IN (" + sources + ")) AS U";
                SqlUnpivot actual = unpivot((SqlSelect) converter.convert(parser.parse(sql)));
                SqlUnpivot official = unpivot((SqlSelect) SqlParser.create(sql).parseQuery());
                assertThat(actual.includeNulls).isEqualTo(official.includeNulls);
                assertThat(actual.measureList.equalsDeep(official.measureList, Litmus.IGNORE)).isTrue();
                assertThat(actual.axisList.equalsDeep(official.axisList, Litmus.IGNORE)).isTrue();
                assertThat(actual.inList.equalsDeep(official.inList, Litmus.IGNORE)).isTrue();
            }
        }
    }

    @Test
    void unpivotSqlRoundTripRetainsLabelsNullModeAndOutputAlias() {
        var parser = new AntlrSqlParser();
        for (String mode : List.of("", " INCLUDE NULLS", " EXCLUDE NULLS")) {
            String sql = "SELECT * FROM T UNPIVOT" + mode
                    + " (AMOUNT FOR LABEL IN (Q1 AS 'first', Q2 AS 'second')) AS U";
            Query original = (Query) parser.parse(sql);
            Query roundTrip = (Query) parser.parse(new AstPrinter().print(original));
            assertThat(roundTrip).isEqualTo(original);
        }
    }

    @Test
    void unaliasedUnpivotExcludesNullsAndUsesColumnNames() throws Exception {
        var plan = plan("SELECT * FROM T UNPIVOT (AMOUNT FOR LABEL IN (Q1, Q2))");
        assertRows(plan, List.of("1", "Q1", "10"), List.of("1", "Q2", "20"), List.of("2", "Q2", "40"));
        assertWireNames(plan);
    }

    @Test
    void labelledUnpivotKeepsExactSourceValuesAndNullPolicy() throws Exception {
        var excluded = plan("SELECT * FROM T UNPIVOT EXCLUDE NULLS "
                + "(AMOUNT FOR LABEL IN (Q1 AS 'first', Q2 AS 'second')) AS U");
        assertRows(excluded, List.of("1", "first", "10"), List.of("1", "second", "20"),
                List.of("2", "second", "40"));
        assertWireNames(excluded);

        var included = plan("SELECT * FROM T UNPIVOT INCLUDE NULLS "
                + "(AMOUNT FOR LABEL IN (Q1 AS 'first', Q2 AS 'second')) AS U");
        assertRows(included, List.of("1", "first", "10"), List.of("1", "second", "20"),
                Arrays.asList("2", "first", null), List.of("2", "second", "40"),
                Arrays.asList("3", "first", null), Arrays.asList("3", "second", null));
        assertWireNames(included);

        var mixed = plan("SELECT * FROM T UNPIVOT (AMOUNT FOR LABEL IN (Q1, Q2 AS 'second'))");
        assertRows(mixed, List.of("1", "Q1", "10"), List.of("1", "second", "20"), List.of("2", "second", "40"));
        assertWireNames(mixed);
    }

    private static SqlUnpivot unpivot(SqlSelect select) {
        var from = select.getFrom();
        assertThat(from.getKind()).isEqualTo(SqlKind.AS);
        return ((SqlCall) from).operand(0);
    }

    private static RelNode plan(String sql) {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add("T", new RevenueTable());
        return new PangrovaPlanner(schema).plan(sql).plan();
    }

    @SafeVarargs
    private static void assertRows(RelNode plan, List<String>... expected) throws Exception {
        assertThat(plan.getRowType().getFieldNames()).containsExactly("ID", "LABEL", "AMOUNT");
        // Evaluate this actual logical tree with Calcite's reference SQL execution.
        var dialect = CalciteSqlDialect.DEFAULT;
        String sql = new RelToSqlConverter(dialect).visitRoot(plan).asStatement().toSqlString(dialect).getSql();
        List<List<String>> rows = new ArrayList<>();
        try (var connection = DriverManager.getConnection("jdbc:calcite:")) {
            connection.unwrap(CalciteConnection.class).getRootSchema().add("T", new RevenueTable());
            try (var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
                while (result.next()) {
                    List<String> row = new ArrayList<>();
                    for (int i = 1; i <= result.getMetaData().getColumnCount(); i++) {
                        String value = result.getString(i);
                        row.add(value == null ? null : value.stripTrailing());
                    }
                    rows.add(row);
                }
            }
        }
        assertThat(rows).containsExactlyInAnyOrder(expected);
    }

    private static void assertWireNames(RelNode plan) throws Exception {
        var converted = new SubstraitConverter().convert(plan);
        var wire = io.substrait.proto.Plan.parseFrom(new SubstraitPlanSerializer().serialize(converted));
        assertThat(wire.getRelations(0).getRoot().getNamesList()).containsExactly("ID", "LABEL", "AMOUNT");
    }

    private static final class RevenueTable extends AbstractTable implements ScannableTable {
        @Override
        public RelDataType getRowType(RelDataTypeFactory types) {
            return types.builder().add("ID", SqlTypeName.INTEGER)
                    .add("Q1", SqlTypeName.INTEGER).nullable(true)
                    .add("Q2", SqlTypeName.INTEGER).nullable(true).build();
        }

        @Override
        public Enumerable<Object[]> scan(DataContext context) {
            return Linq4j.asEnumerable(new Object[][]{{1, 10, 20}, {2, null, 40}, {3, null, null}});
        }
    }
}
