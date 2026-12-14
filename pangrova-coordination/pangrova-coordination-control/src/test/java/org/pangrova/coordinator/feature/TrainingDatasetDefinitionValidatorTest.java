package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.common.crypto.Sha256Digests;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetDefinitionValidatorTest {
    private static final String DEFINITION = """
            {"source_snapshots":{"lake.raw.source":"42"},
             "source_query":"SELECT id,label FROM lake.raw.source",
             "schema":{"id":"BIGINT","label":"VARCHAR"},
             "lineage":["lake.raw.source"],"retention_until_epoch_ms":1893456000000,"read_strategy":"MATERIALIZED"}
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
                        java.util.List.of(new org.pangrova.planner.analysis.SplitSourceDescriptor(org.pangrova.planner.metadata.catalog.PlanningRelationAuthority.physical(new org.pangrova.connector.api.metadata.table.QualifiedTableName("lake", "raw", "source")), org.pangrova.connector.api.metadata.Constraint.EMPTY, java.util.List.of("label"), java.util.Optional.empty())),
                        java.util.List.of("label"), java.util.List.of(), java.util.List.of(), 0, 0)), java.util.List.of());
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
    void oneDefinitionShapeRequiresAnExplicitReadStrategy() {
        assertThat(validator.validate(DEFINITION).strategy().name()).isEqualTo("MATERIALIZED");
        assertThat(validator.validate(DEFINITION.replace("MATERIALIZED", "SNAPSHOT")).strategy().name())
                .isEqualTo("SNAPSHOT");
        assertThatThrownBy(() -> validator.validate(DEFINITION.replace(",\"read_strategy\":\"MATERIALIZED\"", "")))
                .hasMessageContaining("explicit read_strategy");
        assertThatThrownBy(() -> validator.validate(DEFINITION.replace("MATERIALIZED", "UNKNOWN")))
                .hasMessageContaining("Unsupported Dataset read_strategy");
        assertThat(validator.validate(DEFINITION).canonicalJson()).contains("\"read_strategy\"");
    }

    @Test
    void onlyTheInternalOwnerCanAttachAnImmutablePartitionDeclaration() {
        var base = validator.validate(DEFINITION.replace("MATERIALIZED", "SNAPSHOT"));
        var fingerprint = "a".repeat(64);
        var declared = validator.enrollDeclaredPartition(base, fingerprint);
        assertThat(declared.canonicalJson()).contains(fingerprint);
        assertThat(declared.sha256()).isNotEqualTo(base.sha256());
        assertThat(declared.sourceSnapshots()).isEqualTo(base.sourceSnapshots());
        var logical = stored(declared, declared.canonicalJson());
        assertThat(TrainingDatasetDefinitionValidator.isDeclaredPartition(logical)).isTrue();
        assertThat(validator.restoreDeclaredPartition(logical).definition()).isEqualTo(declared);
        var changed = stored(declared, declared.canonicalJson().replace(fingerprint, "b".repeat(64)));
        assertThatThrownBy(() -> validator.restoreDeclaredPartition(changed))
                .hasMessageContaining("immutable Dataset");
        assertThatThrownBy(() -> validator.validatePublic(declared.canonicalJson(), false))
                .hasMessageContaining("definition");
        assertThatThrownBy(() -> validator.enrollDeclaredPartition(validator.validate(DEFINITION), fingerprint))
                .hasMessageContaining("one original immutable source");
    }

    private static TrainingDatasetVersion stored(TrainingDatasetDefinitionValidator.Definition definition,
            String raw) {
        byte[] plan = {1};
        return new TrainingDatasetVersion(new TrainingDatasetId("tenant", "lake", "ml", "candidate"), 1,
                "owner", definition.sourceSnapshots(), Map.of(), null, plan, Sha256Digests.sha256Hex(plan),
                org.pangrova.ai.control.enums.FeatureSplitKind.ALL, 0, "{\"kind\":\"ALL\"}",
                definition.schemaJson(), definition.lineageJson(), raw, definition.sha256(), Instant.EPOCH);
    }

    @Test
    void definitionCanonicalizesWhitespaceAndObjectOrderOnly() {
        var first = validator.validate(DEFINITION);
        var second = validator.validate(DEFINITION.replace("\"id\":\"BIGINT\",\"label\":\"VARCHAR\"",
                "\"label\":\"VARCHAR\",\"id\":\"BIGINT\"").replace("\n", ""));
        assertThat(first).isEqualTo(second);
        assertThat(first.primary().name().toString()).isEqualTo("lake.raw.source");
        assertThat(first.primary().snapshot()).isEqualTo("42");
    }

    @Test
    void sourceVectorIsCanonicalBoundedAndHasNoImplicitSelectors() {
        String multi = DEFINITION.replace("\"lake.raw.source\":\"42\"",
                "\"other.raw.second\":\"7\",\"lake.raw.source\":\"42\"")
                .replace("[\"lake.raw.source\"]", "[\"lake.raw.source\",\"other.raw.second\"]")
                .replace("MATERIALIZED", "SNAPSHOT");
        var definition = validator.validate(multi);
        assertThat(definition.sources()).extracting(source -> source.name().toString())
                .containsExactly("lake.raw.source", "other.raw.second");
        assertThat(definition.sourceSnapshots()).containsEntry("lake.raw.source", "42")
                .containsEntry("other.raw.second", "7");
        assertThat(validator.validate(multi.replace(
                "\"other.raw.second\":\"7\",\"lake.raw.source\":\"42\"",
                "\"lake.raw.source\":\"42\",\"other.raw.second\":\"7\""))).isEqualTo(definition);
        assertThatThrownBy(() -> validator.validate(multi.replace("other.raw.second", "LAKE.RAW.SOURCE")))
                .hasMessageContaining("collide");
        assertThatThrownBy(() -> validator.validate(multi.replace(",\"other.raw.second\"", "")))
                .hasMessageContaining("every exact declared source");
        assertThatThrownBy(() -> validator.validate(multi.replace("SNAPSHOT", "MATERIALIZED")))
                .hasMessageContaining("Multi-source materialized");
        var candidate = validator.validateMaterializedQualification(multi.replace("SNAPSHOT", "MATERIALIZED"));
        assertThat(candidate.sourceSnapshots()).isEqualTo(definition.sourceSnapshots());
        assertThat(candidate.strategy().name()).isEqualTo("MATERIALIZED");
        var ordinaryQualified = validator.validatePublic(multi.replace("SNAPSHOT", "MATERIALIZED"), true);
        assertThat(ordinaryQualified).isEqualTo(candidate);

        assertThatThrownBy(() -> validator.validate(DEFINITION.replace("\"42\"", "\"042\"")))
                .hasMessageContaining("canonical positive decimal");
        var tooMany = new java.util.LinkedHashMap<String, String>();
        for (int i = 0; i < 17; i++) tooMany.put("lake.raw.table_" + i, "1");
        String encoded = org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(tooMany);
        assertThatThrownBy(() -> validator.validate(DEFINITION.replace(
                "{\"lake.raw.source\":\"42\"}", encoded))).hasMessageContaining("bounded nonempty");
    }

    @Test
    void oldTrainingFieldsAndUntrustedPhysicalFieldsAreRejected() {
        for (String extra : java.util.List.of(
                "\"feature_versions\":{},",
                "\"label\":\"label\",",
                "\"split\":{\"kind\":\"ALL\"},",
                "\"artifactUri\":\"s3://object/foreign\",")) {
            assertThatThrownBy(() -> validator.validate(DEFINITION.replace("\"lineage\":", extra + "\"lineage\":")))
                    .hasMessageContaining("supported fields");
        }
    }

    @Test
    void duplicateKeysTrailingJsonAndInvalidSchemaRejectBeforePlanning() {
        assertThatThrownBy(() -> validator.validate(DEFINITION.replace("\"read_strategy\":\"MATERIALIZED\"",
                "\"read_strategy\":\"MATERIALIZED\",\"read_strategy\":\"SNAPSHOT\"")))
                .hasMessageContaining("strict JSON");
        assertThatThrownBy(() -> validator.validate(DEFINITION + "{}"))
                .hasMessageContaining("strict JSON");
        assertThatThrownBy(() -> validator.validate(DEFINITION.replace(
                "\"id\":\"BIGINT\",\"label\":\"VARCHAR\"", "")))
                .hasMessageContaining("schema must be nonempty");
    }

}
