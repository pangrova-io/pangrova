package org.pangrova.planner.analysis;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlWindow;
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

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Named windows and their inline equivalents share the actual standard SQL semantics. */
class NamedWindowAstPlanningTest {
    @Test
    void declarationsAndReferencesMatchOfficialCalciteAst() throws Exception {
        var parser = new AntlrSqlParser();
        var converter = new AstToSqlNodeConverter();
        for (String declaration : List.of("PARTITION BY REGION ORDER BY ID",
                "PARTITION BY REGION ORDER BY ID DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
                "PARTITION BY REGION ORDER BY ID RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW")) {
            String sql = "SELECT SUM(AMOUNT) OVER W, COUNT(*) OVER W FROM T WINDOW W AS (" + declaration + ")";
            Query query = (Query) parser.parse(sql);
            var roundTrip = (Query) parser.parse(new AstPrinter().print(query));
            assertThat(roundTrip.windowDefinitions()).containsExactlyElementsOf(query.windowDefinitions());
            assertThat(roundTrip.selectItems()).containsExactlyElementsOf(query.selectItems());

            SqlSelect actual = (SqlSelect) converter.convert(query);
            SqlSelect official = (SqlSelect) SqlParser.create(sql).parseQuery();
            assertThat(actual.getWindowList()).hasSize(1);
            SqlWindow window = (SqlWindow) actual.getWindowList().get(0);
            assertThat(window.getDeclName().getSimple()).isEqualTo("W");
            assertThat(actual.getWindowList().equalsDeep(official.getWindowList(), Litmus.IGNORE)).isTrue();
            for (var expr : actual.getSelectList()) {
                SqlNode reference = ((SqlCall) expr).operand(1);
                assertThat(reference).isInstanceOf(SqlIdentifier.class);
                assertThat(((SqlIdentifier) reference).getSimple()).isEqualTo("W");
            }
            assertThat(actual.getSelectList().equalsDeep(official.getSelectList(), Litmus.IGNORE)).isTrue();
        }
    }

    @Test
    void namedWindowsUseExactlyTheInlineRelationalAndCanonicalWireSemantics() throws Exception {
        var planner = planner();
        for (String spec : List.of("PARTITION BY REGION ORDER BY ID",
                "PARTITION BY REGION ORDER BY ID DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
                "PARTITION BY REGION ORDER BY ID RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW")) {
            assertEquivalent(planner,
                    "SELECT ID, SUM(AMOUNT) OVER W AS TOTAL, COUNT(*) OVER W AS N FROM T WINDOW W AS ("
                            + spec + ")",
                    "SELECT ID, SUM(AMOUNT) OVER (" + spec + ") AS TOTAL, COUNT(*) OVER (" + spec + ") AS N FROM T");
        }
        assertEquivalent(planner,
                "SELECT ID, ROW_NUMBER() OVER W1 AS RN, SUM(AMOUNT) OVER W2 AS TOTAL FROM T "
                        + "WINDOW W1 AS (PARTITION BY REGION ORDER BY ID), "
                        + "W2 AS (PARTITION BY ID ORDER BY AMOUNT)",
                "SELECT ID, ROW_NUMBER() OVER (PARTITION BY REGION ORDER BY ID) AS RN, "
                        + "SUM(AMOUNT) OVER (PARTITION BY ID ORDER BY AMOUNT) AS TOTAL FROM T");
    }

    @Test
    void existingQualifyPredicateUsesTheNamedDeclarationInsideItsOriginalRewrite() throws Exception {
        assertEquivalent(planner(),
                "SELECT ID FROM T QUALIFY ROW_NUMBER() OVER W = 1 "
                        + "WINDOW W AS (PARTITION BY REGION ORDER BY ID)",
                "SELECT ID FROM T QUALIFY ROW_NUMBER() OVER (PARTITION BY REGION ORDER BY ID) = 1");
    }

    private static void assertEquivalent(PangrovaPlanner planner, String namedSql, String inlineSql) throws Exception {
        var named = planner.plan(namedSql).plan();
        var inline = planner.plan(inlineSql).plan();
        assertThat(RelOptUtil.toString(named)).contains("LogicalWindow", "partition");
        assertThat(RelOptUtil.toString(named)).isEqualTo(RelOptUtil.toString(inline));
        assertThat(named.getRowType()).isEqualTo(inline.getRowType());

        var converter = new SubstraitConverter();
        var serializer = new SubstraitPlanSerializer();
        var namedWire = io.substrait.proto.Plan.parseFrom(serializer.serialize(converter.convert(named)));
        var inlineWire = io.substrait.proto.Plan.parseFrom(serializer.serialize(converter.convert(inline)));
        assertThat(namedWire).isEqualTo(inlineWire);
    }

    private static PangrovaPlanner planner() {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add("T", new AbstractTable() {
            @Override
            public RelDataType getRowType(RelDataTypeFactory types) {
                return types.builder().add("ID", SqlTypeName.INTEGER).add("REGION", SqlTypeName.INTEGER)
                        .add("AMOUNT", SqlTypeName.INTEGER).build();
            }
        });
        return new PangrovaPlanner(schema);
    }
}
