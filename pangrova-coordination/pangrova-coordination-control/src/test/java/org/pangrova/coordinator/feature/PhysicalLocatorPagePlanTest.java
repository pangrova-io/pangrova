package org.pangrova.coordinator.feature;

import io.substrait.proto.Plan;
import io.substrait.proto.SortField;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.pangrova.planner.generation.PhysicalRowLocatorPlanAugmenter;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PhysicalLocatorPagePlanTest {
    @Test
    void boundedKeysetSortKeepsExactProtectedExpressionsAndPhysicalPosition() throws Exception {
        var original = compile("SELECT CASE WHEN id > 3 THEN 'masked' ELSE text END AS body "
                + "FROM rows WHERE id > 1");
        var source = new java.util.ArrayList<String>();
        var cursor = original.getRelations(0).getRoot().getInput();
        while (!cursor.hasRead()) cursor = cursor.hasProject() ? cursor.getProject().getInput()
                : cursor.getFilter().getInput();
        source.addAll(cursor.getRead().getNamedTable().getNamesList());
        var page = Plan.parseFrom(new PhysicalLocatorPagePlan(original.toByteArray(), source).page(17, 3));
        var root = page.getRelations(0).getRoot();
        assertThat(root.getNamesList()).containsExactly(BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN,
                "body");
        var fetch = root.getInput().getFetch();
        assertThat(fetch.getCountExpr().getLiteral().getI64()).isEqualTo(3);
        assertThat(fetch.getOffsetExpr().getLiteral().getI64()).isZero();
        var sort = fetch.getInput().getSort();
        assertThat(sort.getSortsCount()).isOne();
        assertThat(sort.getSorts(0).getDirection()).isEqualTo(SortField.SortDirection.SORT_DIRECTION_ASC_NULLS_LAST);
        var filter = sort.getInput().getFilter();
        var condition = filter.getCondition().getScalarFunction();
        assertThat(condition.getArguments(1).getValue().getLiteral().getI64()).isEqualTo(17);
        var refer = condition.getArguments(0).getValue().getSelection().getDirectReference().getStructField();
        assertThat(refer.getField()).isZero();
        assertThat(page.getExtensionsList()).containsAll(original.getExtensionsList());
        assertThat(page.getExtensionsList()).anyMatch(e -> e.hasExtensionFunction()
                && e.getExtensionFunction().getFunctionAnchor() == condition.getFunctionReference()
                && e.getExtensionFunction().getName().equals("gt:i64_i64"));
        assertThat(filter.getInput()).isEqualTo(Plan.parseFrom(
                PhysicalRowLocatorPlanAugmenter.prepend(original.toByteArray(), source))
                .getRelations(0).getRoot().getInput());
        var layout = SubstraitRelationLayout.describe(root.getInput()).outputSchema();
        assertThat(layout.getStruct().getTypes(0).hasI64()).isTrue();
        assertThat(layout.getNamesCount()).isEqualTo(2);
        assertThatThrownBy(() -> new PhysicalLocatorPagePlan(original.toByteArray(), source).page(-2, 3))
                .hasMessageContaining("bounds");
        assertThatThrownBy(() -> new PhysicalLocatorPagePlan(original.toByteArray(), source).page(-1, 65_536))
                .hasMessageContaining("bounds");
    }

    @Test
    void projectedPageRetainsProtectedMapAndOrdersOnlySelectedOutputs() throws Exception {
        var original = compile("SELECT id, CASE WHEN id > 3 THEN 'masked' ELSE text END AS body, "
                + "id AS other FROM rows WHERE id > 1");
        var scan = original.getRelations(0).getRoot().getInput();
        while (!scan.hasRead()) scan = scan.hasProject() ? scan.getProject().getInput()
                : scan.getFilter().getInput();
        var plan = new PhysicalLocatorPagePlan(original.toByteArray(), scan.getRead().getNamedTable().getNamesList());
        var full = Plan.parseFrom(plan.page(17, 3)).getRelations(0).getRoot();
        var selected = Plan.parseFrom(plan.page(17, 3, java.util.List.of("other", "body")))
                .getRelations(0).getRoot();
        assertThat(selected.getNamesList()).containsExactly(
                BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN, "other", "body");
        assertThat(selected.getInput().getProject().getInput()).isEqualTo(full.getInput());
        assertThat(selected.getInput().getProject().getCommon().getEmit().getOutputMappingList())
                .containsExactly(0, 3, 2);
        var types = SubstraitRelationLayout.rootSchema(selected).getStruct().getTypesList();
        assertThat(types.get(0).hasI64()).isTrue();
        assertThat(types.get(1).hasI64()).isTrue();
        assertThat(types.get(2).hasVarchar() || types.get(2).hasString()).isTrue();
    }

    @Test
    void projectedLogicalVectorTypesFollowFinalColumnOrderBeforeLocatorOffset() {
        var first = org.pangrova.protocol.v2.ResultColumnLogicalType.newBuilder().setColumnIndex(0)
                .setLogicalType(org.pangrova.protocol.type.VectorLogicalType.create(3)).build();
        var last = first.toBuilder().setColumnIndex(2)
                .setLogicalType(org.pangrova.protocol.type.VectorLogicalType.create(5)).build();
        var projection = PhysicalLocatorPagePlan.Projection.resolve(java.util.List.of("a", "id", "b"),
                java.util.List.of("b", "id"));
        assertThat(projection.logicalTypes(java.util.List.of(first, last)))
                .containsExactly(last.toBuilder().setColumnIndex(0).build());
    }

    @Test
    void actualNativeInventoryAdmitsTheAddedKeysetShape() throws Exception {
        var path = org.pangrova.testing.testkit.TestProjectPaths.findProjectRoot().resolve(
                "pangrova-protocol/src/test/resources/function-contracts/actual-native-catalogue.bin");
        var inventory = org.pangrova.protocol.v2.CapabilityInventory.parseFrom(
                java.nio.file.Files.readAllBytes(path));
        assertThat(PhysicalLocatorPagePlan.supportsPage(inventory)).isTrue();
        assertThat(PhysicalLocatorPagePlan.supportsPage(org.pangrova.protocol.v2.CapabilityInventory
                .getDefaultInstance())).isFalse();
    }

    private static Plan compile(String sql) throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add("rows", new AbstractTable() {
            @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                return factory.builder().add("id", SqlTypeName.BIGINT).add("text", SqlTypeName.VARCHAR, 100).build();
            }
        });
        var relation = new PangrovaPlanner(schema).plan(sql).plan();
        return Plan.parseFrom(new SubstraitPlanSerializer().serialize(new SubstraitConverter().convert(relation)));
    }
}
