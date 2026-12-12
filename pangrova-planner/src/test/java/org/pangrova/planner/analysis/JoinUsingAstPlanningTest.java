package org.pangrova.planner.analysis;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.JoinConditionType;
import org.apache.calcite.sql.SqlJoin;
import org.apache.calcite.sql.SqlSelect;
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

/** Ordinary SQL joins preserve standard USING semantics through the relational plan. */
class JoinUsingAstPlanningTest {
    @Test
    void usingPreservesTheOfficialCalciteJoinConditionAndColumnOrder() throws Exception {
        var parser = new AntlrSqlParser();
        var converter = new AstToSqlNodeConverter();
        for (String kind : List.of("JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN")) {
            for (String using : List.of("ID", "ID, REGION", "REGION, ID")) {
                String sql = "SELECT * FROM L " + kind + " R USING (" + using + ")";
                Query query = (Query) parser.parse(sql);
                var roundTrip = (Query) parser.parse(new AstPrinter().print(query));
                assertThat(roundTrip.joins()).containsExactlyElementsOf(query.joins());
                SqlJoin actual = (SqlJoin) ((SqlSelect) converter.convert(query)).getFrom();
                SqlJoin official = (SqlJoin) ((SqlSelect) SqlParser.create(sql).parseQuery()).getFrom();
                assertThat(actual.getConditionType()).isEqualTo(JoinConditionType.USING);
                assertThat(actual.equalsDeep(official, Litmus.IGNORE)).isTrue();
            }
        }
    }

    @Test
    void usingCreatesExactEqualityKeysAndOneOutputColumnPerSharedKey() {
        var planner = planner();
        assertJoin(planner, "SELECT * FROM L JOIN R USING (ID)", JoinRelType.INNER,
                List.of(0), List.of(1), "ID", "REGION", "LV", "REGION0", "RV");
        assertJoin(planner, "SELECT * FROM L LEFT JOIN R USING (ID, REGION)", JoinRelType.LEFT,
                List.of(0, 1), List.of(1, 0), "ID", "REGION", "LV", "RV");
        assertJoin(planner, "SELECT * FROM L RIGHT JOIN R USING (ID, REGION)", JoinRelType.RIGHT,
                List.of(0, 1), List.of(1, 0), "ID", "REGION", "LV", "RV");
        assertJoin(planner, "SELECT * FROM L FULL JOIN R USING (ID, REGION)", JoinRelType.FULL,
                List.of(0, 1), List.of(1, 0), "ID", "REGION", "LV", "RV");
    }

    @Test
    void usingKeepsJoinKeysAndMergedOutputAcrossNativeWireProduction() throws Exception {
        var planner = planner();
        var converter = new SubstraitConverter();
        var serializer = new SubstraitPlanSerializer();
        for (var type : List.of(JoinRelType.INNER, JoinRelType.LEFT, JoinRelType.RIGHT, JoinRelType.FULL)) {
            String sql = "SELECT * FROM L " + type.name() + " JOIN R USING (ID, REGION)";
            var plan = converter.convert(planner.plan(sql).plan());
            assertThat(plan.getRoots().get(0).getNames()).containsExactly("ID", "REGION", "LV", "RV");
            var wire = io.substrait.proto.Plan.parseFrom(serializer.serialize(plan));
            assertThat(wire.getRelations(0).getRoot().getNamesList())
                    .containsExactly("ID", "REGION", "LV", "RV");
            var join = findWireJoin(wire.getRelations(0).getRoot().getInput());
            assertThat(join).isNotNull();
            assertThat(join.hasExpression()).isTrue();
            String expected = type == JoinRelType.FULL ? "OUTER" : type.name();
            assertThat(join.getType().name()).isEqualTo("JOIN_TYPE_" + expected);
        }
    }

    private static io.substrait.proto.JoinRel findWireJoin(io.substrait.proto.Rel rel) {
        if (rel.hasJoin()) {
            return rel.getJoin();
        }
        if (rel.hasProject()) {
            return findWireJoin(rel.getProject().getInput());
        }
        return null;
    }

    @Test
    void existingOnAndCrossJoinsPreserveTheirOriginalSemantics() throws Exception {
        var parser = new AntlrSqlParser();
        var converter = new AstToSqlNodeConverter();
        for (String sql : List.of("SELECT * FROM L JOIN R ON L.ID = R.ID",
                "SELECT * FROM L CROSS JOIN R")) {
            SqlJoin actual = (SqlJoin) ((SqlSelect) converter.convert(parser.parse(sql))).getFrom();
            SqlJoin official = (SqlJoin) ((SqlSelect) SqlParser.create(sql).parseQuery()).getFrom();
            assertThat(actual.equalsDeep(official, Litmus.IGNORE)).isTrue();
        }
        assertJoin(planner(), "SELECT * FROM L JOIN R ON L.ID = R.ID", JoinRelType.INNER,
                List.of(0), List.of(1), "ID", "REGION", "LV", "REGION0", "ID0", "RV");
        assertJoin(planner(), "SELECT * FROM L CROSS JOIN R", JoinRelType.INNER,
                List.of(), List.of(), "ID", "REGION", "LV", "REGION0", "ID0", "RV");
    }

    private static void assertJoin(PangrovaPlanner planner, String sql, JoinRelType type,
            List<Integer> leftKeys, List<Integer> rightKeys, String... fieldNames) {
        RelNode plan = planner.plan(sql).plan();
        Join join = findJoin(plan);
        assertThat(join).isNotNull();
        assertThat(join.getJoinType()).isEqualTo(type);
        assertThat(join.analyzeCondition().leftKeys).containsExactlyElementsOf(leftKeys);
        assertThat(join.analyzeCondition().rightKeys).containsExactlyElementsOf(rightKeys);
        assertThat(plan.getRowType().getFieldNames()).containsExactly(fieldNames);
    }

    private static Join findJoin(RelNode node) {
        if (node instanceof Join join) {
            return join;
        }
        for (RelNode input : node.getInputs()) {
            Join found = findJoin(input);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static PangrovaPlanner planner() {
        CalciteSchema root = CalciteSchema.createRootSchema(false);
        root.add("L", table("ID", "REGION", "LV"));
        root.add("R", table("REGION", "ID", "RV"));
        return new PangrovaPlanner(root);
    }

    private static AbstractTable table(String... columnNames) {
        return new AbstractTable() {
            @Override
            public RelDataType getRowType(RelDataTypeFactory types) {
                var builder = types.builder();
                for (String name : columnNames) {
                    builder.add(name, SqlTypeName.INTEGER);
                }
                return builder.build();
            }
        };
    }
}
