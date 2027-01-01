package org.pangrova.protocol.catalog;

import io.substrait.proto.NamedStruct;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactDependency;
import org.pangrova.protocol.v2.CapabilityInvocation;
import org.pangrova.protocol.v2.NamedExpressionArgument;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.TableFunctionDetail;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeAnnTaskPlanTest {
    @Test
    void generatedReadRequiresTheDeclaredTargetAndExactSourceLocatorFields() {
        var overlay = OperatorBinding.newBuilder().setPlanNodeId("read-1")
                .setCapability(BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef()).build();
        var index = OperatorBinding.newBuilder().addArtifacts(ArtifactBinding.newBuilder()
                .addDependencies(ArtifactDependency.newBuilder().setKind("GENERATED_VECTOR_TARGET")
                        .setId("catalog.schema.table").setVersion("embedding"))).build();
        var schema = NamedStruct.newBuilder().addNames("$pangrova$source_object_id")
                .addNames("$pangrova$row_position").addNames("embedding")
                .setStruct(Type.Struct.newBuilder()
                        .addTypes(Type.newBuilder().setString(Type.String.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)))
                        .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)))
                        .addTypes(Type.newBuilder().setList(Type.List.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)
                                .setType(Type.newBuilder().setFp32(Type.FP32.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED))))));
        var invoke = CapabilityInvocation.newBuilder().setCapability(overlay.getCapability())
                .addArguments(argument("source_object_id", 0)).addArguments(argument("row_position", 1));
        var detail = TableFunctionDetail.newBuilder().setPlanNodeId(overlay.getPlanNodeId())
                .setInvocation(invoke).setOutputSchema(schema).build();
        NativeAnnTaskPlan.requireGeneratedOverlay(detail, overlay, index);
        for (var altered : java.util.List.of(
                detail.toBuilder().setPlanNodeId("another").build(),
                detail.toBuilder().setOutputSchema(schema.setNames(2, "other")).build(),
                detail.toBuilder().setInvocation(invoke.setArguments(1, argument("row_position", 0))).build(),
                detail.toBuilder().setInvocation(detail.getInvocation().toBuilder()
                        .setCapability(BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef())).build())) {
            assertThatThrownBy(() -> NativeAnnTaskPlan.requireGeneratedOverlay(altered, overlay, index))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> NativeAnnTaskPlan.requireGeneratedOverlay(detail, overlay,
                index.toBuilder().setArtifacts(0, ArtifactBinding.getDefaultInstance()).build()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static NamedExpressionArgument argument(String name, int ordinal) {
        return NamedExpressionArgument.newBuilder().setName(name)
                .setExpression(SubstraitRelationLayout.rootFieldReference(ordinal)).build();
    }
}
