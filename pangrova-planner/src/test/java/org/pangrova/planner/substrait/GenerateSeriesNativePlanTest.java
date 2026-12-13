package org.pangrova.planner.substrait;

import org.pangrova.governance.api.enums.ColumnDerivationKind;

import io.substrait.proto.Rel;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalTableFunctionScan;
import org.junit.jupiter.api.Test;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.validation.NativeCapabilityRegistry;
import org.pangrova.planner.validation.SubstraitPlanValidator;
import org.pangrova.planner.enums.ValidationStatus;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.RelationDetailEnvelope;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GenerateSeriesNativePlanTest {
    private final PangrovaPlanner planner = new PangrovaPlanner();
    private final SubstraitConverter converter = new SubstraitConverter();

    @Test
    void correlatedSeriesReferencesInputFieldsAndPreservesThePrefix() throws Exception {
        String sql = "SELECT r.lo, r.hi, s.n FROM (VALUES (1,3), (4,2), (8,9)) AS r(lo,hi) "
                + "CROSS JOIN LATERAL TABLE(GENERATE_SERIES(r.lo, r.hi, 1)) AS s(n)";
        var result = planner.plan(sql);
        var plan = converter.convert(result.plan(), result.preOptimizationColumnNames());
        assertThat(new SubstraitPlanValidator(NativeCapabilityRegistry.defaults())
                .validate(plan).status()).isEqualTo(ValidationStatus.FULLY_NATIVE);
        var wire = io.substrait.proto.Plan.parseFrom(new SubstraitPlanSerializer().serialize(plan));
        Rel relation = wire.getRelations(0).getRoot().getInput();
        while (relation.hasProject()) relation = relation.getProject().getInput();
        assertThat(relation.hasExtensionSingle()).as(wire.toString()).isTrue();
        var detail = relation.getExtensionSingle().getDetail()
                .unpack(RelationDetailEnvelope.class).getTableFunction();
        assertThat(detail.getInvocation().getCapability()).isEqualTo(BuiltInCapabilityCatalog.generateSeriesPlanRef());
        assertThat(detail.getOutputSchema().getStruct().getTypesCount()).isEqualTo(3);
        for (int i = 0; i < 2; i++) {
            var ref = detail.getInvocation().getArguments(i).getExpression().getSelection();
            assertThat(ref.hasRootReference()).isTrue();
            assertThat(ref.getDirectReference().getStructField().getField()).isEqualTo(i);
        }
        assertThat(detail.getInvocation().getArguments(2).getExpression().getLiteral().getI64()).isOne();
        var printed = planner.plan(new AstPrinter().print(new AntlrSqlParser().parse(sql)));
        assertThat(new SubstraitPlanSerializer().serialize(
                converter.convert(printed.plan(), printed.preOptimizationColumnNames()))).isEqualTo(wire.toByteArray());
    }

    @Test
    void correlatedSeriesRefusesZeroStepAndNonFieldExpressionsBeforeDispatch() {
        String prefix = "SELECT s.n FROM (VALUES (1,3)) AS r(lo,hi) CROSS JOIN LATERAL TABLE(GENERATE_SERIES(";
        assertThatThrownBy(() -> converter.convert(planner.plan(prefix + "r.lo,r.hi,0)) AS s(n)").plan()))
                .hasMessageContaining("step must not be zero");
        assertThatThrownBy(() -> converter.convert(planner.plan(prefix + "r.lo+1,r.hi)) AS s(n)").plan()))
                .hasMessageContaining("direct lateral input fields");
    }

    @Test
    void directThreeArgumentSeriesUsesNativeTableFunctionRelation() throws Exception {
        var result = planner.plan("SELECT n FROM GENERATE_SERIES(10, 1, -3) AS s(n)");
        assertThat(containsTableFunction(result.plan())).isTrue();
        var plan = converter.convert(result.plan(), result.preOptimizationColumnNames());
        assertThat(new SubstraitPlanValidator(NativeCapabilityRegistry.defaults())
                .validate(plan).status()).isEqualTo(ValidationStatus.FULLY_NATIVE);
        Rel relation = io.substrait.proto.Plan.parseFrom(
                new SubstraitPlanSerializer().serialize(plan))
                .getRelations(0).getRoot().getInput();
        while (!relation.hasExtensionLeaf()) {
            assertThat(relation.hasProject()).isTrue();
            relation = relation.getProject().getInput();
        }
        var source = relation.getExtensionLeaf();
        var detail = source.getDetail().unpack(RelationDetailEnvelope.class).getTableFunction();
        assertThat(detail.getInvocation().getCapability())
                .isEqualTo(BuiltInCapabilityCatalog.generateSeriesPlanRef());
        assertThat(detail.getInvocation().getArgumentsList().stream()
                .map(arg -> arg.getExpression().getLiteral().getI64()))
                .containsExactly(10L, 1L, -3L);
        assertThat(detail.getOutputSchema().getNamesList()).containsExactly("val");
        assertThat(detail.getOutputSchema().getStruct().getTypes(0).hasI64()).isTrue();
    }

    @Test
    void printingPreservesOrdinarySeriesArgumentsAndTheCanonicalNativePlan() throws Exception {
        var parser = new AntlrSqlParser();
        var printer = new AstPrinter();
        record SeriesCase(String sql, List<Long> arguments, String outputName) {}

        for (var sample : List.of(
                new SeriesCase("SELECT n FROM GENERATE_SERIES(10, 1, -3) AS s(n)", List.of(10L, 1L, -3L), "n"),
                new SeriesCase("SELECT n FROM TABLE(GENERATE_SERIES(2, 8, 2)) AS s(n)", List.of(2L, 8L, 2L), "n"),
                new SeriesCase("SELECT * FROM GENERATE_SERIES(1, 3)", List.of(1L, 3L), "val"),
                new SeriesCase("SELECT \"event id\" FROM GENERATE_SERIES(3, 9, 3) AS s(\"event id\")",
                        List.of(3L, 9L, 3L), "event id"))) {
            var original = planner.plan(sample.sql());
            var printed = planner.plan(printer.print(parser.parse(sample.sql())));
            assertThat(printed.preOptimizationColumnNames()).isEqualTo(original.preOptimizationColumnNames());
            var serializer = new SubstraitPlanSerializer();
            var originalWire = io.substrait.proto.Plan.parseFrom(serializer.serialize(
                    converter.convert(original.plan(), original.preOptimizationColumnNames())));
            var printedWire = io.substrait.proto.Plan.parseFrom(serializer.serialize(
                    converter.convert(printed.plan(), printed.preOptimizationColumnNames())));
            assertThat(printedWire).isEqualTo(originalWire);
            assertThat(printedWire.getRelations(0).getRoot().getNamesList()).containsExactly(sample.outputName());
            var relation = printedWire.getRelations(0).getRoot().getInput();
            while (!relation.hasExtensionLeaf()) {
                assertThat(relation.hasProject()).isTrue();
                relation = relation.getProject().getInput();
            }
            var detail = relation.getExtensionLeaf().getDetail()
                    .unpack(RelationDetailEnvelope.class).getTableFunction();
            assertThat(detail.getInvocation().getCapability())
                    .isEqualTo(BuiltInCapabilityCatalog.generateSeriesPlanRef());
            assertThat(detail.getInvocation().getArgumentsList().stream()
                    .map(argument -> argument.getExpression().getLiteral().getI64()))
                    .containsExactlyElementsOf(sample.arguments());
        }
    }

    @Test
    void wrappedTwoArgumentSeriesDoesNotMaterializeValues() {
        var result = planner.plan("SELECT * FROM TABLE(GENERATE_SERIES(1, 1000000000))");
        assertThat(containsTableFunction(result.plan())).isTrue();
        assertThat(converter.convert(result.plan()).getRoots()).hasSize(1);
    }

    @Test
    void generatedSeriesOutputHasNoPhysicalSourceColumn() {
        var query = planner.plan("SELECT * FROM TABLE(GENERATE_SERIES(1, 3))").toPlannedQuery();
        var columns = query.columnLineage();
        assertThat(columns).hasSize(1);
        assertThat(columns.get(0).sourceColumns()).isEmpty();
        assertThat(columns.get(0).expression())
                .isEqualTo(ColumnDerivationKind.TRANSFORM);
    }

    @Test
    void projectedSeriesOutputRemainsDerivedWithoutPhysicalSource() {
        var query = planner.plan("SELECT n + 1 AS next_n FROM GENERATE_SERIES(3, 1, -1) AS s(n)")
                .toPlannedQuery();
        var columns = query.columnLineage();
        assertThat(columns).hasSize(1);
        assertThat(columns.get(0).outputColumn()).isEqualTo("next_n");
        assertThat(columns.get(0).sourceColumns()).isEmpty();
        assertThat(columns.get(0).expression())
                .isEqualTo(ColumnDerivationKind.TRANSFORM);
    }

    @Test
    void signedInt64BoundsRemainExactInPhysicalArguments() throws Exception {
        var result = planner.plan("SELECT * FROM GENERATE_SERIES("
                + "-9223372036854775808, 9223372036854775807, 9223372036854775807)");
        var proto = io.substrait.proto.Plan.parseFrom(
                new SubstraitPlanSerializer().serialize(converter.convert(result.plan())));
        Rel relation = proto.getRelations(0).getRoot().getInput();
        while (!relation.hasExtensionLeaf()) {
            assertThat(relation.hasProject()).isTrue();
            relation = relation.getProject().getInput();
        }
        var arguments = relation.getExtensionLeaf().getDetail()
                .unpack(RelationDetailEnvelope.class).getTableFunction()
                .getInvocation().getArgumentsList();
        assertThat(arguments.stream().map(arg -> arg.getExpression().getLiteral().getI64()))
                .containsExactly(Long.MIN_VALUE, Long.MAX_VALUE, Long.MAX_VALUE);
    }

    @Test
    void zeroStepFailsBeforeDispatch() {
        assertThatThrownBy(() -> converter.convert(planner.plan(
                "SELECT * FROM GENERATE_SERIES(1, 10, 0)").plan()))
                .hasMessageContaining("step must not be zero");
    }

    private static boolean containsTableFunction(RelNode relation) {
        if (relation instanceof LogicalTableFunctionScan) return true;
        return relation.getInputs().stream().anyMatch(GenerateSeriesNativePlanTest::containsTableFunction);
    }
}
