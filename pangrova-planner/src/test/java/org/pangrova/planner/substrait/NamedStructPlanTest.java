package org.pangrova.planner.substrait;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.pangrova.planner.analysis.PangrovaPlanner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NamedStructPlanTest {
    private PangrovaPlanner planner() {
        var root = CalciteSchema.createRootSchema(false, false);
        root.add("source", new AbstractTable() {
            @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                return factory.builder().add("id", SqlTypeName.BIGINT).nullable(true)
                        .add("spec", SqlTypeName.INTEGER).build();
            }
        });
        return new PangrovaPlanner(root);
    }

    @Test void namedFieldsRemainAddressableAfterWholeRowAggregation() throws Exception {
        var plan = planner().plan("SELECT g.chosen.spec_id, g.chosen.snapshot_id FROM "
                + "(SELECT MAX_BY(ROW(spec_id => spec, snapshot_id => id), id) AS chosen FROM source) g");
        assertThat(plan.plan().getRowType().getFieldNames()).containsExactly("spec_id", "snapshot_id");
        assertThat(new SubstraitPlanSerializer().serialize(new SubstraitConverter().convert(plan.plan())))
                .isNotEmpty();
    }

    @Test void fieldOfComputedRowRetainsItsCaseExpressionOnTheWire() throws Exception {
        var plan = planner().plan("SELECT g.item.snapshot_id FROM (SELECT CASE WHEN spec = 1 "
                + "THEN ROW(snapshot_id => id + 1, spec_id => spec) "
                + "ELSE ROW(snapshot_id => id + 2, spec_id => spec) END AS item FROM source) g");
        var bytes = new SubstraitPlanSerializer().serialize(new SubstraitConverter().convert(plan.plan()));
        var wire = io.substrait.proto.Plan.parseFrom(bytes);
        var field = wire.getRelations(0).getRoot().getInput().getProject().getExpressions(0).getSelection();

        assertThat(field.hasRootReference()).isFalse();
        assertThat(field.getExpression().hasIfThen()).isTrue();
        assertThat(field.getDirectReference().hasStructField()).isTrue();
        assertThat(field.getDirectReference().getStructField().getField()).isZero();
    }

    @Test void mixedFieldsKeepPositionalNamesAndNullability() {
        var plan = planner().plan("SELECT STRUCT(named => id, spec) AS value FROM source");
        var type = plan.plan().getRowType().getFieldList().get(0).getType();
        assertThat(type.getFieldNames()).containsExactly("named", "EXPR$1");
        assertThat(type.getFieldList().get(0).getType().isNullable()).isTrue();
    }

    @Test void quotedNamesAndEscapesRemainAddressable() {
        var plan = planner().plan("SELECT r.value.\"Spec ID\", r.value.\"snap\"\"id\" FROM "
                + "(SELECT ROW(\"Spec ID\" => spec, \"snap\"\"id\" => id) AS value FROM source) r");
        assertThat(plan.plan().getRowType().getFieldNames()).containsExactly("Spec ID", "snap\"id");
    }

    @Test void nestedQueryOutputRetainsDelimitedStructFieldsThroughDeclarationParsing() {
        var plan = new org.pangrova.planner.analysis.SqlCompiler().compileToPlannedQuery(
                "SELECT ARRAY[ROW(\"Spec ID\" => 1, \"snap\"\"id\" => CAST(2 AS BIGINT))] AS value");
        var declaration = org.pangrova.parser.build.type.RawSqlTypeParser.parse(
                plan.queryOutputColumnTypeNames().get(0));
        assertThat(declaration.toCanonicalString()).isEqualTo(
                "ARRAY(STRUCT(\"Spec ID\" INTEGER, \"snap\"\"id\" BIGINT))");
    }

    @Test void simpleAndSearchedCaseUseBooleanConditionsInCalcite() throws Exception {
        for (String expression : java.util.List.of("CASE spec WHEN 1 THEN id ELSE 0 END",
                "CASE WHEN spec = 1 THEN id ELSE 0 END", "CASE id WHEN NULL THEN 1 ELSE 2 END")) {
            var plan = planner().plan("SELECT " + expression + " AS value FROM source GROUP BY " + expression);
            assertThat(new SubstraitPlanSerializer().serialize(new SubstraitConverter().convert(plan.plan())))
                    .isNotEmpty();
        }
    }

    @Test void duplicateDeclaredFieldsAreRejected() {
        assertThatThrownBy(() -> planner().plan("SELECT ROW(same => id, SAME => spec) FROM source"))
                .hasMessageContaining("Duplicate struct field name");
    }
}
