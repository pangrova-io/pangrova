package org.pangrova.planner.analysis;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.rel2sql.RelToSqlConverter;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.dialect.CalciteSqlDialect;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.TableFunctionDetail;

import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Position-first POSEXPLODE uses the same typed UNNEST operator as SQL ordinality. */
class PositionedExpansionPlanningTest {
    private static final String ARRAY = "ARRAY['alpha', 'bravo']";

    @Test
    void standalonePositionFirstUsesIntegerPositionAndRetainsElementValues() throws Exception {
        var explicit = plan("SELECT * FROM TABLE(POSEXPLODE(" + ARRAY + ")) AS t(pos, item)");
        assertValues(explicit, List.of("pos", "item"),
                List.of(SqlTypeName.INTEGER, SqlTypeName.CHAR),
                List.of("1", "alpha"), List.of("2", "bravo"));
        var implicit = plan("SELECT * FROM TABLE(POSEXPLODE(" + ARRAY + "))");
        assertValues(implicit, List.of("ORDINALITY", "EXPR$0"),
                List.of(SqlTypeName.INTEGER, SqlTypeName.CHAR),
                List.of("1", "alpha"), List.of("2", "bravo"));
    }

    @Test
    void correlatedPositionRestartsForEveryLeftRowAndSurvivesRoundTrip() throws Exception {
        for (String function : List.of("POSEXPLODE(ARRAY[CAST(d.id AS VARCHAR), 'value'])",
                "TABLE(POSEXPLODE(ARRAY[CAST(d.id AS VARCHAR), 'value']))")) {
            String sql = "SELECT d.id, t.pos, t.item FROM (VALUES (10), (20)) AS d(id), LATERAL "
                    + function + " AS t(pos, item)";
            var parser = new AntlrSqlParser();
            String printed = new AstPrinter().print(parser.parse(sql));
            assertThat(parser.parse(printed)).isEqualTo(parser.parse(sql));
            var original = plan(sql);
            var roundTrip = plan(printed);
            assertValues(original, List.of("id", "pos", "item"),
                    List.of(SqlTypeName.INTEGER, SqlTypeName.INTEGER, SqlTypeName.VARCHAR),
                    List.of("10", "1", "10"), List.of("10", "2", "value"),
                    List.of("20", "1", "20"), List.of("20", "2", "value"));
            assertThat(wire(roundTrip)).isEqualTo(wire(original));
        }
    }

    @Test
    void standardUnnestKeepsValueBeforeOneBasedOrdinality() throws Exception {
        assertValues(plan("SELECT * FROM UNNEST(" + ARRAY + ") WITH ORDINALITY AS t(item, pos)"),
                List.of("item", "pos"), List.of(SqlTypeName.CHAR, SqlTypeName.INTEGER),
                List.of("alpha", "1"), List.of("bravo", "2"));
    }

    @Test
    void nullElementAndExistingScalarAliasKeepValueIdentity() throws Exception {
        assertValues(plan("SELECT * FROM TABLE(POSEXPLODE(ARRAY[CAST(NULL AS VARCHAR), 'value']))"),
                List.of("ORDINALITY", "EXPR$0"), List.of(SqlTypeName.INTEGER, SqlTypeName.VARCHAR),
                Arrays.asList("1", null), List.of("2", "value"));
        assertValues(plan("SELECT * FROM TABLE(POSEXPLODE(" + ARRAY + ")) AS t"),
                List.of("ORDINALITY", "t"), List.of(SqlTypeName.INTEGER, SqlTypeName.CHAR),
                List.of("1", "alpha"), List.of("2", "bravo"));
        assertValues(plan("SELECT t FROM TABLE(POSEXPLODE(" + ARRAY + ")) AS t"),
                List.of("t"), List.of(SqlTypeName.CHAR), List.of("alpha"), List.of("bravo"));
    }

    @Test
    void existingMapAndRowExpansionPreservesEveryValueField() throws Exception {
        assertValues(plan("SELECT * FROM TABLE(POSEXPLODE(MAP['key', 7])) AS t(pos, k, v)"),
                List.of("pos", "k", "v"), List.of(SqlTypeName.INTEGER, SqlTypeName.VARCHAR, SqlTypeName.INTEGER),
                List.of("1", "key", "7"));
        assertValues(plan("SELECT * FROM TABLE(POSEXPLODE(ARRAY[ROW(42, 'label')]))"),
                List.of("ORDINALITY", "EXPR$0", "EXPR$1"),
                List.of(SqlTypeName.INTEGER, SqlTypeName.INTEGER, SqlTypeName.CHAR),
                List.of("1", "42", "label"));
    }

    @Test
    void declaredFieldAliasesKeepNamedRowFieldsAndPositionSeparate() throws Exception {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add("T", new AbstractTable() {
            @Override
            public RelDataType getRowType(RelDataTypeFactory types) {
                var row = types.builder().add("ORDINALITY", SqlTypeName.INTEGER)
                        .add("LABEL", SqlTypeName.VARCHAR).build();
                return types.builder().add("ID", SqlTypeName.INTEGER)
                        .add("ITEMS", types.createArrayType(row, -1)).build();
            }
        });
        var result = new PangrovaPlanner(schema).plan(
                "SELECT ID, POS, A, B FROM T, LATERAL POSEXPLODE(ITEMS) AS E(POS, A, B)");
        assertSchema(result, List.of("ID", "POS", "A", "B"),
                List.of(SqlTypeName.INTEGER, SqlTypeName.INTEGER, SqlTypeName.INTEGER, SqlTypeName.VARCHAR));
        assertUnnest(wire(result));
    }

    private static PlanResult plan(String sql) {
        return new PangrovaPlanner().plan(sql);
    }

    @SafeVarargs
    private static void assertValues(PlanResult result, List<String> names, List<SqlTypeName> types,
            List<String>... expected) throws Exception {
        assertSchema(result, names, types);
        var dialect = CalciteSqlDialect.DEFAULT;
        String referenceSql = new RelToSqlConverter(dialect).visitRoot(result.plan())
                .asStatement().toSqlString(dialect).getSql();
        var rows = new ArrayList<List<String>>();
        // Execute the planner's actual relational expression using Calcite's reference JDBC engine.
        // Native/Velox row execution is covered separately by the real integration suite.
        try (var connection = DriverManager.getConnection("jdbc:calcite:");
                var statement = connection.createStatement();
                var values = statement.executeQuery(referenceSql)) {
            while (values.next()) {
                var row = new ArrayList<String>();
                for (int i = 1; i <= values.getMetaData().getColumnCount(); i++) {
                    row.add(values.getString(i));
                }
                rows.add(row);
            }
        }
        assertThat(rows).containsExactlyInAnyOrder(expected);
        assertUnnest(wire(result));
    }

    private static void assertSchema(PlanResult result, List<String> names, List<SqlTypeName> types)
            throws Exception {
        assertThat(result.preOptimizationColumnNames()).containsExactlyElementsOf(names);
        assertThat(result.plan().getRowType().getFieldList().stream().map(field -> field.getType().getSqlTypeName()))
                .containsExactlyElementsOf(types);
        var root = wire(result).getRelations(0).getRoot();
        assertThat(root.getNamesList()).containsExactlyElementsOf(names);
        var schema = SubstraitRelationLayout.describe(root.getInput()).outputSchema().getStruct();
        assertThat(schema.getTypesCount()).isEqualTo(types.size());
        for (int i = 0; i < types.size(); i++) {
            if (types.get(i) == SqlTypeName.INTEGER) {
                assertThat(schema.getTypes(i).hasI32()).isTrue();
            }
        }
    }

    private static io.substrait.proto.Plan wire(PlanResult result) throws Exception {
        var plan = new SubstraitConverter().convert(result.plan(), result.preOptimizationColumnNames());
        return io.substrait.proto.Plan.parseFrom(new SubstraitPlanSerializer().serialize(plan));
    }

    private static void assertUnnest(io.substrait.proto.Plan wire) throws Exception {
        var rel = wire.getRelations(0).getRoot().getInput();
        while (rel.hasProject()) {
            rel = rel.getProject().getInput();
        }
        assertThat(rel.hasExtensionSingle()).isTrue();
        TableFunctionDetail detail = rel.getExtensionSingle().getDetail()
                .unpack(RelationDetailEnvelope.class).getTableFunction();
        assertThat(detail.getInvocation().getCapability()).isEqualTo(BuiltInCapabilityCatalog.unnestPlanRef());
        var position = detail.getInvocation().getOptionsList().stream()
                .filter(option -> option.getName().equals("with_ordinality")).findFirst().orElseThrow();
        assertThat(position.getValue().getBoolValue()).isTrue();
    }
}
