package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetDefinitionValidatorTest {
    private static final String DEFINITION = """
            {"source_snapshots":{"lake.raw.source":"42"},
             "source_query":"SELECT id,label FROM lake.raw.source",
             "feature_versions":{},"label":"label","split":{"kind":"ALL"},
             "schema":{"id":"BIGINT","label":"VARCHAR"},
             "lineage":["lake.raw.source"],"retention_until_epoch_ms":1893456000000}
            """;
    private final TrainingDatasetDefinitionValidator validator = new TrainingDatasetDefinitionValidator();

    @Test
    void canonicalPlannerProjectionAndTabularFormatHaveIndependentSchemaIdentities() {
        var schema = io.substrait.proto.NamedStruct.newBuilder().addNames("label")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder()
                        .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED).addTypes(
                        io.substrait.proto.Type.newBuilder().setI64(io.substrait.proto.Type.I64.newBuilder()
                                .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_NULLABLE)))).build();
        var read = io.substrait.proto.Rel.newBuilder().setRead(io.substrait.proto.ReadRel.newBuilder()
                .setBaseSchema(schema).setNamedTable(io.substrait.proto.ReadRel.NamedTable.newBuilder()
                        .addNames("lake").addNames("raw").addNames("source"))).build();
        var plan = io.substrait.proto.Plan.newBuilder().addRelations(io.substrait.proto.PlanRel.newBuilder()
                .setRoot(io.substrait.proto.RelRoot.newBuilder().setInput(read).addNames("label"))).build();
        var graph = new org.pangrova.planner.analysis.AuthorizedStageGraph(
                org.pangrova.planner.enums.StageTerminalPurpose.RELATIONAL_EXPORT,
                java.util.List.of(new org.pangrova.planner.analysis.AuthorizedStageGraph.SerializedStage(
                        0, 1, "OUTPUT", new org.pangrova.planner.api.fragment.SerializedPlanFragment(
                                plan.toByteArray(), java.util.List.of(), java.util.List.of()),
                        java.util.List.of(), java.util.List.of("label"), java.util.List.of(), java.util.List.of(),
                        0, 0)), java.util.List.of());
        var relation = new org.pangrova.planner.analysis.AuthorizedRelation(plan.toByteArray(), java.util.List.of(),
                java.util.List.of("label"), java.util.List.of("BIGINT"), "effective", true,
                java.util.Map.of(), java.util.Map.of(), graph);
        var physical = DurableTabularExportPlanner.trainingOutputSchema(relation);
        var export = org.pangrova.planner.generation.TabularExportPlanBuilder.build(relation.planBytes());
        String physicalSha = org.pangrova.common.crypto.Sha256Digests.sha256Hex(physical.toByteArray());
        assertThat(physical.getNamesList()).containsExactly("label");
        assertThat(physicalSha).isNotEqualTo(java.util.HexFormat.of().formatHex(
                export.format().getSchemaSha256().toByteArray()));
        var dependencies = org.pangrova.generation.api.dependency.GenerationDependencySet.sourceSnapshotWithOutputSchema(
                "lake.raw.source", "42", physicalSha);
        assertThat(dependencies.hasOutputSchema("lake.raw.source", "42", physicalSha)).isTrue();
        assertThat(dependencies.hasOutputSchema("lake.raw.source", "42", "f".repeat(64))).isFalse();
        var mismatchedSink = org.pangrova.protocol.v2.OperatorBinding.newBuilder().setPlanNodeId(export.planNodeId())
                .setOutputArtifact(org.pangrova.protocol.v2.ArtifactWriteBinding.newBuilder()
                        .setTabularOutputSchema(physical.toBuilder().setNames(0, "other"))).build();
        assertThatThrownBy(() -> FeatureExportStageGraph.prepare(graph, "job", "lake.raw.source",
                java.util.List.of(), mismatchedSink, 1, java.util.Optional.empty()))
                .hasMessageContaining("terminal fragment");
    }

    @Test
    void newDatasetRequiresExplicitStrategyButNoTrainingLabelOrSplit() {
        String definition = """
                {"source_snapshots":{"lake.raw.source":"42"},
                 "source_query":"SELECT id FROM lake.raw.source",
                 "schema":{"id":"BIGINT"},"lineage":["lake.raw.source"],
                 "retention_until_epoch_ms":1893456000000,"read_strategy":"SNAPSHOT"}
                """;
        var selected = validator.validateNew(definition);
        assertThat(selected.label()).isNull();
        assertThat(selected.strategy().name()).isEqualTo("SNAPSHOT");
        assertThat(validator.validateNew(definition.replace("SNAPSHOT", "MATERIALIZED")).strategy().name())
                .isEqualTo("MATERIALIZED");
        assertThatThrownBy(() -> validator.validateNew(DEFINITION)).hasMessageContaining("explicit read_strategy");
        // Historical metadata retains its canonical JSON/digest; no strategy is added implicitly on re-read.
        assertThat(validator.validate(DEFINITION).strategy().name()).isEqualTo("MATERIALIZED");
        assertThat(validator.validate(DEFINITION).canonicalJson()).doesNotContain("read_strategy");
    }

    @Test
    void definitionCanonicalizesWhitespaceAndObjectOrderOnly() {
        var first = validator.validate(DEFINITION);
        var second = validator.validate(DEFINITION.replace("\"id\":\"BIGINT\",\"label\":\"VARCHAR\"",
                "\"label\":\"VARCHAR\",\"id\":\"BIGINT\"").replace("\n", ""));
        assertThat(first).isEqualTo(second);
        assertThat(first.source().toString()).isEqualTo("lake.raw.source");
        assertThat(first.snapshot()).isEqualTo("42");
    }

    @Test
    void unsupportedSplitFeatureOverlayAndUntrustedPhysicalFieldsAreRejected() {
        assertThatThrownBy(() -> validator.validate(DEFINITION.replace("\"ALL\"", "\"RANDOM\"")))
                .hasMessageContaining("explicit ALL split");
        assertThatThrownBy(() -> validator.validate(DEFINITION.replace("\"feature_versions\":{}",
                "\"feature_versions\":{\"other\":2}")))
                .hasMessageContaining("feature version overlays");
        assertThatThrownBy(() -> validator.validate(DEFINITION.replace("\"lineage\":",
                "\"artifactUri\":\"s3://object/foreign\",\"lineage\":")))
                .hasMessageContaining("supported fields");
    }

    @Test
    void duplicateKeysTrailingJsonAndMissingLabelRejectBeforePlanning() {
        assertThatThrownBy(() -> validator.validate(DEFINITION.replace("\"label\":\"label\"",
                "\"label\":\"label\",\"label\":\"id\"")))
                .hasMessageContaining("strict JSON");
        assertThatThrownBy(() -> validator.validate(DEFINITION + "{}"))
                .hasMessageContaining("strict JSON");
        assertThatThrownBy(() -> validator.validate(DEFINITION.replace("\"label\":\"VARCHAR\"",
                "\"different\":\"VARCHAR\""))).hasMessageContaining("label column");
    }
}
