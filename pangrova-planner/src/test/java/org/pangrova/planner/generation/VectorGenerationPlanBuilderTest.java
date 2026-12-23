package org.pangrova.planner.generation;

import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.protocol.generation.GeneratedValuesOverlayPlanBinder;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.OperatorBinding;

import io.substrait.proto.Plan;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactFormatRef;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.protocol.v2.RelationDetailEnvelope;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VectorGenerationPlanBuilderTest {

    @ParameterizedTest
    @MethodSource("nativeArtifactContracts")
    void buildsDeterministicCanonicalArtifactSink(
            CapabilityRef buildCapability, ArtifactFormatRef format) throws Exception {
        GenerationPlan first = VectorGenerationPlanBuilder.build(
                List.of("lake", "db", "items"), "embedding",
                buildCapability, format);
        GenerationPlan second = VectorGenerationPlanBuilder.build(
                List.of("lake", "db", "items"), "embedding",
                buildCapability, format);

        assertThat(first.planBytes()).isEqualTo(second.planBytes());
        assertThat(first.capability()).isEqualTo(buildCapability);
        assertThat(first.format()).isEqualTo(format);
        assertThat(first.rowLocator())
                .isEqualTo(BuiltInCapabilityCatalog.physicalRowLocatorContract());
        Plan plan = Plan.parseFrom(first.planBytes());
        SubstraitProtocolVersion.validate(plan);
        assertThat(plan.getRelations(0).getRoot().getNamesList()).isEmpty();
        var extension = plan.getRelations(0).getRoot().getInput().getExtensionSingle();
        assertThat(extension.getInput().getRead().getBaseSchema().getNamesList())
                .containsExactly(BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN, "embedding");
        var types = extension.getInput().getRead().getBaseSchema().getStruct().getTypesList();
        assertThat(types.get(0).getI64().getNullability())
                .isEqualTo(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED);
        assertThat(types.get(1).getList().getNullability())
                .isEqualTo(io.substrait.proto.Type.Nullability.NULLABILITY_NULLABLE);
        assertThat(types.get(1).getList().getType().getFp32().getNullability())
                .isEqualTo(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED);
        assertThat(extension.getInput().getRead().getNamedTable().getNamesList())
                .containsExactly("lake", "db", "items");
        RelationDetailEnvelope envelope = extension.getDetail()
                .unpack(RelationDetailEnvelope.class);
        assertThat(envelope.getArtifactBuild().getPlanNodeId())
                .isEqualTo(first.planNodeId());
        assertThat(envelope.getArtifactBuild().getInvocation().getArgumentsList())
                .extracting(argument -> argument.getName())
                .containsExactly("row_position", "vector");
    }

    @ParameterizedTest
    @MethodSource("nativeArtifactContracts")
    void rejectsReservedOrIncompleteNames(
            CapabilityRef buildCapability, ArtifactFormatRef format) {
        assertThatThrownBy(() -> VectorGenerationPlanBuilder.build(
                List.of("items"), BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN,
                buildCapability, format)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VectorGenerationPlanBuilder.build(
                List.of(), "embedding", buildCapability, format))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @MethodSource("nativeArtifactContracts")
    void replacesGeneratedVectorWithoutLosingTheOriginalPhysicalRowPosition(
            CapabilityRef buildCapability, ArtifactFormatRef format) throws Exception {
        var table = List.of("lake", "db", "items");
        var original = Plan.parseFrom(VectorGenerationPlanBuilder.build(
                table, "embedding", buildCapability, format).planBytes());
        var binding = OperatorBinding.newBuilder().setPlanNodeId("generated-input")
                .setCapability(BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef())
                .addArtifacts(ArtifactBinding.newBuilder().setArtifactId("retained-generated-publication")).build();
        var request = new GeneratedValuesOverlayPlanBinder.ReadOverlay(0, table, "embedding", binding);
        // The ordinary SQL path must still reject internal physical-locator columns.
        assertThatThrownBy(() -> GeneratedValuesOverlayPlanBinder.resolve(original, reads -> List.of(request)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("physical read schema");
        var result = GeneratedValuesOverlayPlanBinder.bindNativeVectorBuild(original, request);
        var plan = Plan.parseFrom(result.planBytes());
        SubstraitProtocolVersion.validate(plan);
        var root = plan.getRelations(0).getRoot();
        SubstraitRelationLayout.rootSchema(root);
        var sink = root.getInput().getExtensionSingle();
        assertThat(sink.getDetail()).isEqualTo(original.getRelations(0).getRoot()
                .getInput().getExtensionSingle().getDetail());
        var emitted = sink.getInput().getProject();
        assertThat(emitted.getCommon().getEmit().getOutputMappingList()).containsExactly(0, 1);
        var restored = emitted.getInput().getProject();
        assertThat(restored.getCommon().getEmit().getOutputMappingList()).containsExactly(0, 2);
        var overlay = restored.getInput().getExtensionSingle();
        var detail = overlay.getDetail().unpack(RelationDetailEnvelope.class).getTableFunction();
        assertThat(detail.getOutputSchema().getNamesList()).containsExactly(
                BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN, "$pangrova$source_object_id", "embedding");
        assertThat(detail.getInvocation().getArgumentsList())
                .extracting(argument -> argument.getExpression().getSelection()
                        .getDirectReference().getStructField().getField()).containsExactly(1, 0);
        var physical = overlay.getInput().getRead();
        assertThat(physical.getBaseSchema().getNamesList()).containsExactly(
                BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN, "embedding", "$pangrova$source_object_id");
        assertThat(physical.getCommon().getEmit().getOutputMappingList()).containsExactly(0, 2);
        assertThat(result.operatorBindings()).containsExactly(binding);
        var originalSink = original.getRelations(0).getRoot().getInput().getExtensionSingle();
        var swappedRead = originalSink.getInput().getRead().toBuilder()
                .setBaseSchema(originalSink.getInput().getRead().getBaseSchema().toBuilder()
                        .setNames(0, "untrusted_position"));
        var swapped = original.toBuilder().setRelations(0, original.getRelations(0).toBuilder()
                .setRoot(original.getRelations(0).getRoot().toBuilder().setInput(
                        original.getRelations(0).getRoot().getInput().toBuilder()
                                .setExtensionSingle(originalSink.toBuilder()
                                        .setInput(originalSink.getInput().toBuilder().setRead(swappedRead)))))).build();
        assertThatThrownBy(() -> GeneratedValuesOverlayPlanBinder.bindNativeVectorBuild(swapped, request))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("physical row position");
        assertThatThrownBy(() -> GeneratedValuesOverlayPlanBinder.bindNativeVectorBuild(original,
                new GeneratedValuesOverlayPlanBinder.ReadOverlay(1, table, "embedding", binding)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("canonical artifact sink");
        assertThatThrownBy(() -> GeneratedValuesOverlayPlanBinder.bindNativeVectorBuild(original,
                new GeneratedValuesOverlayPlanBinder.ReadOverlay(0, table, "other", binding)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original sink");
    }

    private static Stream<Arguments> nativeArtifactContracts() {
        return Stream.of(
                Arguments.of(
                        BuiltInCapabilityCatalog.hnswArtifactBuildPlanRef(),
                        BuiltInCapabilityCatalog.hnswArtifactFormat()),
                Arguments.of(
                        BuiltInCapabilityCatalog.ivfPqArtifactBuildPlanRef(),
                        BuiltInCapabilityCatalog.ivfPqArtifactFormat()),
                Arguments.of(
                        BuiltInCapabilityCatalog.diskAnnArtifactBuildPlanRef(),
                        BuiltInCapabilityCatalog.diskAnnArtifactFormat()));
    }
}
