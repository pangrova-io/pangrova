package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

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
    void externalMediaPagesRequireTheirOriginalRootAndExactSuccessor() {
        var horizon = java.time.Instant.parse("2035-01-01T00:00:00Z");
        var object = new org.pangrova.common.file.ExactObjectRevision(
                org.pangrova.common.enums.StorageType.S3, "a".repeat(64), "stage/media.bin", "v1", 30);
        var declarations = java.util.stream.IntStream.range(0, 9)
                .mapToObj(i -> new org.pangrova.ai.control.feature.DatasetExternalMediaManifest.DeclaredMember(
                        "frame-%02d".formatted(i), java.util.UUID.randomUUID(), java.time.Instant.EPOCH, "media",
                        java.util.UUID.randomUUID(), 1, "media.bin", object, "b".repeat(64), i, 1)).toList();
        var root = new org.pangrova.ai.control.feature.DatasetExternalMediaManifest("c".repeat(64), horizon,
                declarations.stream().map(member -> member.prove(object, member.objectSha256(), horizon)).toList());
        var selected = new TrainingDatasetStatementService.ExternalMediaAuthority(root.definitionSha256(), horizon,
                new org.pangrova.ai.control.feature.DatasetExternalMediaManifest.Declaration(declarations));
        var firstPage = new org.pangrova.ai.control.feature.DatasetExternalMediaManifest.Page(
                root.sha256(), root.definitionSha256(), horizon, 9, 0, root.members().subList(0, 8));
        var lastPage = new org.pangrova.ai.control.feature.DatasetExternalMediaManifest.Page(
                root.sha256(), root.definitionSha256(), horizon, 9, 1, root.members().subList(8, 9));
        var first = TrainingDatasetStatementService.requireOriginalExternalMediaPage(selected, firstPage, 0, null);
        assertThat(first.rootSha256()).isEqualTo(root.sha256());
        assertThat(first.members()).hasSize(8);
        assertThat(first.nextPage()).isEqualTo(1);
        var last = TrainingDatasetStatementService.requireOriginalExternalMediaPage(
                selected, lastPage, 1, root.sha256());
        assertThat(last.members()).extracting(member -> member.memberId()).containsExactly("frame-08");
        assertThat(last.nextPage()).isNull();
        assertThatThrownBy(() -> TrainingDatasetStatementService.requireOriginalExternalMediaPage(
                selected, lastPage, 1, null)).hasMessageContaining("original verified root");
        assertThatThrownBy(() -> TrainingDatasetStatementService.requireOriginalExternalMediaPage(
                selected, lastPage, 1, "d".repeat(64))).hasMessageContaining("original verified root");
        assertThatThrownBy(() -> TrainingDatasetStatementService.requireOriginalExternalMediaPage(
                selected, lastPage, 2, root.sha256())).hasMessageContaining("original version");
        var checks = new java.util.ArrayList<Integer>();
        java.util.function.IntFunction<org.pangrova.ai.control.feature.DatasetExternalMediaManifest.Page> loader =
                ordinal -> {
                    checks.add(ordinal);
                    return TrainingDatasetStatementService.requireOriginalExternalMediaPage(
                            selected, ordinal == 0 ? firstPage : lastPage, ordinal, root.sha256());
                };
        var late = mediaWindow("frame-08", "late", 8);
        var early = mediaWindow("frame-00", "early", 0);
        var lateAgain = mediaWindow("frame-08", "late-again", 8);
        var plan = DatasetExternalMediaBatchSelection.resolve(selected.declaration(),
                java.util.List.of(late, early, lateAgain), loader);
        assertThat(checks).containsExactly(1, 0);
        assertThat(plan).extracting(member -> member.retained().memberId()).containsExactly("frame-08", "frame-00");
        assertThat(plan.get(0).windows()).extracting(DatasetExternalMediaWindowBatch.Request::requestId)
                .containsExactly("late", "late-again");
        assertThatThrownBy(() -> DatasetExternalMediaBatchSelection.resolve(selected.declaration(),
                java.util.List.of(early, mediaWindow("frame-08", "forbidden-byte", 9)), loader))
                .hasMessageContaining("admitted member interval");
        assertThatThrownBy(() -> DatasetExternalMediaBatchSelection.resolve(selected.declaration(),
                java.util.List.of(early, mediaWindow("not-admitted", "unknown", 0)), loader))
                .hasMessageContaining("not in this Dataset version");

    }

    private static DatasetExternalMediaWindowBatch.SelectedRequest mediaWindow(String member, String id, long offset) {
        return new DatasetExternalMediaWindowBatch.SelectedRequest(member,
                new DatasetExternalMediaWindowBatch.Request(id,
                        new org.pangrova.file.api.access.StageObjectRetention.Window(offset, 1)));
    }

    @Test
    void externalRawBytesRequireAnActualUntransformedSourcePolicy() {
        var table = new QualifiedTableName("lake", "raw", "source");
        TrainingDatasetStatementService.requireUntransformedExternalMedia(List.of(
                mediaPermission(table, Optional.empty(), Optional.empty())));
        assertThatThrownBy(() -> TrainingDatasetStatementService.requireUntransformedExternalMedia(List.of()))
                .hasMessageContaining("row or column policy");
        assertThatThrownBy(() -> TrainingDatasetStatementService.requireUntransformedExternalMedia(List.of(
                mediaPermission(table, Optional.of("id > 0"), Optional.empty()))))
                .hasMessageContaining("row or column policy");
        assertThatThrownBy(() -> TrainingDatasetStatementService.requireUntransformedExternalMedia(List.of(
                mediaPermission(table, Optional.empty(), Optional.of("NULL")))))
                .hasMessageContaining("row or column policy");
    }

    private static org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission mediaPermission(
            QualifiedTableName table, Optional<String> filter, Optional<String> mask) {
        var policy = new org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot(
                filter, Map.of("id", mask));
        return new org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission(table,
                java.util.Set.of("id"), org.pangrova.security.api.enums.Privilege.SELECT,
                org.pangrova.security.api.enums.AuthorizedReadMode.SECURITY_TRANSFORMED, policy);
    }

    @Test
    void mediaManifestCanonicalizesMemberOrderAndRejectsUnsupportedDatasets() throws Exception {
        var declaration = org.pangrova.common.json.CanonicalJsonMapper.readTree(DEFINITION);
        var root = (com.fasterxml.jackson.databind.node.ObjectNode) declaration;
        var roster = root.putObject("external_media").putArray("members");
        for (String id : List.of("sample-b", "sample-a")) {
            var row = roster.addObject().put("memberId", id)
                    .put("stageId", "db33330d-3bbb-42d9-a589-59750deb31c1")
                    .put("stageRevision", "2026-01-01T00:00:00Z")
                    .put("profileName", "media")
                    .put("profileIncarnation", "f8b46f1e-d49f-4aa5-8832-72fa83f12604")
                    .put("profileRevision", 4).put("path", "media.bin")
                    .put("objectSha256", "f".repeat(64)).put("offset", 5).put("length", 20);
            row.putObject("object").put("provider", "S3").put("scopeSha256", "c".repeat(64))
                    .put("objectKey", "stage/media.bin").put("versionId", "v1").put("sizeBytes", 25);
        }
        assertThatThrownBy(() -> validator.validate(root.toString())).hasMessageContaining("singleton SNAPSHOT");
        root.put("read_strategy", "SNAPSHOT");
        var original = validator.validate(root.toString());
        assertThat(validator.validatePublic(root.toString(), false)).isEqualTo(original);
        assertThat(TrainingDatasetDefinitionValidator.externalMedia(original).orElseThrow().members())
                .extracting(member -> member.memberId()).containsExactly("sample-a", "sample-b");
        var last = roster.remove(1);
        roster.insert(0, last);
        assertThat(validator.validate(root.toString()).sha256()).isEqualTo(original.sha256());
        var derivative = root.putObject("external_media_derivation");
        derivative.putObject("original").put("catalog", "lake").put("schema", "training").put("dataset", "reviewed")
                .put("version", 1).put("manifestSha256", "a".repeat(64)).put("mediaRootSha256", "b".repeat(64));
        derivative.putNull("supersedes").put("programVersion", "redaction-v3").put("programSha256", "c".repeat(64))
                .put("parametersSha256", "d".repeat(64)).putNull("modelSha256").put("outputSchemaSha256", "e".repeat(64));
        derivative.putObject("outputMembers").put("sample-a", "f".repeat(64)).put("sample-b", "f".repeat(64));
        var derived = validator.validate(root.toString());
        assertThat(derived.sha256()).isNotEqualTo(original.sha256());
        assertThat(TrainingDatasetDefinitionValidator.externalMediaDerivation(derived).orElseThrow()
                .original().dataset()).isEqualTo("reviewed");
        assertThat(validator.validate(derived.canonicalJson())).isEqualTo(derived);
        // The actual public CREATE entry keeps original source slices valid,
        // but cannot admit a new derivation that exposes only part of its output.
        var storedSlice = validator.validatePublic(root.toString(), false);
        assertThat(storedSlice).isEqualTo(derived);
        assertThatThrownBy(() -> validator.requireNewDerivedOutput(storedSlice)).hasMessageContaining("complete");
        for (var member : roster) {
            ((com.fasterxml.jackson.databind.node.ObjectNode) member).put("offset", 0).put("length", 25);
        }
        var whole = validator.validatePublic(root.toString(), false);
        assertThat(TrainingDatasetDefinitionValidator.externalMediaDerivation(whole)).isPresent();
        validator.requireNewDerivedOutput(whole);
        // The exact same validator used by the retained public read/replay must
        // still restore historical slices without a rewritten canonical digest.
        assertThat(validator.validatePublic(derived.canonicalJson(), false)).isEqualTo(derived);
        var storedDeclaration = TrainingDatasetDefinitionValidator.externalMedia(storedSlice).orElseThrow();
        var historicalProof = provedMedia(storedSlice);
        storedDeclaration.require(historicalProof);
        assertThat(historicalProof.members()).allSatisfy(member -> {
            assertThat(member.offset()).isEqualTo(5);
            assertThat(member.length()).isEqualTo(20);
        });
        assertThatThrownBy(() -> TrainingDatasetDefinitionValidator.externalMediaDerivation(storedSlice).orElseThrow()
                .requireOutput("e".repeat(64), historicalProof)).hasMessageContaining("complete");
        ((com.fasterxml.jackson.databind.node.ObjectNode) roster.get(0)).put("offset", 5).put("length", 21);
        assertThatThrownBy(() -> validator.validate(root.toString())).hasMessageContaining("external-media");
    }

    @Test
    void ordinaryMultiSourceMediaBindsEveryMemberAndRequiresEverySourcePermission() throws Exception {
        var mapper = org.pangrova.common.json.JsonMapperFactory.shared();
        var root = (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(
                DEFINITION.replace("MATERIALIZED", "SNAPSHOT"));
        root.putObject("source_snapshots").put("lake.raw.source", "42").put("other.raw.second", "7");
        root.putArray("lineage").add("lake.raw.source").add("other.raw.second");
        root.set("source_consistency", org.pangrova.ai.control.feature.DatasetSourceConsistencyEvidence.reference(
                root.path("source_snapshots"), "a".repeat(64)));
        var roster = root.putObject("external_media").putArray("members");
        for (String id : List.of("sample-a", "sample-b")) {
            var row = roster.addObject().put("memberId", id)
                    .put("stageId", "db33330d-3bbb-42d9-a589-59750deb31c1")
                    .put("stageRevision", "2026-01-01T00:00:00Z").put("profileName", "media")
                    .put("profileIncarnation", "f8b46f1e-d49f-4aa5-8832-72fa83f12604")
                    .put("profileRevision", 4).put("path", "media.bin")
                    .put("objectSha256", "f".repeat(64)).put("offset", 5).put("length", 20);
            row.putObject("object").put("provider", "S3").put("scopeSha256", "c".repeat(64))
                    .put("objectKey", "stage/media.bin").put("versionId", "v1").put("sizeBytes", 25);
        }
        assertThatThrownBy(() -> validator.validatePublic(root.toString(), false))
                .hasMessageContaining("one source association per member");
        var map = root.putObject("external_media_sources").put("sample-a", "lake.raw.source")
                .put("sample-b", "other.raw.second");
        var admitted = validator.validatePublic(root.toString(), false);
        assertThat(TrainingDatasetDefinitionValidator.externalMediaAssociation(admitted))
                .containsExactlyInAnyOrderEntriesOf(Map.of("sample-a", "lake.raw.source",
                        "sample-b", "other.raw.second"));
        map.put("sample-a", "other.raw.second");
        assertThat(validator.validatePublic(root.toString(), false).sha256()).isNotEqualTo(admitted.sha256());
        map.put("sample-a", "absent.raw.source");
        assertThatThrownBy(() -> validator.validatePublic(root.toString(), false))
                .hasMessageContaining("exact declared source vector");
        map.put("sample-a", "lake.raw.source");
        var missingConsistency = root.deepCopy();
        missingConsistency.remove("source_consistency");
        assertThatThrownBy(() -> validator.validatePublic(missingConsistency.toString(), false))
                .hasMessageContaining("source consistency");
        var invalidDerived = root.deepCopy();
        invalidDerived.putObject("external_media_derivation");
        assertThatThrownBy(() -> validator.validatePublic(invalidDerived.toString(), false))
                .hasMessageContaining("ordinary inline SNAPSHOT");
        var sources = admitted.sourceSnapshots().keySet();
        var first = mediaPermission(new QualifiedTableName("lake", "raw", "source"), Optional.empty(),
                Optional.empty());
        var second = mediaPermission(new QualifiedTableName("other", "raw", "second"), Optional.empty(),
                Optional.empty());
        TrainingDatasetStatementService.requireExactMultiMediaPermissions(sources, List.of(first, second));
        assertThatThrownBy(() -> TrainingDatasetStatementService.requireExactMultiMediaPermissions(
                sources, List.of(first))).hasMessageContaining("every frozen source");
        assertThatThrownBy(() -> TrainingDatasetStatementService.requireExactMultiMediaPermissions(
                sources, List.of(first, first))).hasMessageContaining("every frozen source");
        var masked = mediaPermission(new QualifiedTableName("other", "raw", "second"), Optional.empty(),
                Optional.of("NULL"));
        assertThatThrownBy(() -> TrainingDatasetStatementService.requireExactMultiMediaPermissions(
                sources, List.of(first, masked))).hasMessageContaining("row or column policy");
    }

    @Test
    void ordinaryPagedMultiSourceKeepsTheExactVectorAndNoInlineOrDerivedBorrowing() throws Exception {
        var mapper = org.pangrova.common.json.JsonMapperFactory.shared();
        var root = (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(
                DEFINITION.replace("MATERIALIZED", "SNAPSHOT"));
        root.putObject("source_snapshots").put("lake.raw.source", "42").put("other.raw.second", "7");
        root.putArray("lineage").add("lake.raw.source").add("other.raw.second");
        root.set("source_consistency", org.pangrova.ai.control.feature.DatasetSourceConsistencyEvidence.reference(
                root.path("source_snapshots"), "a".repeat(64)));
        root.putObject("external_media").put("format", "dataset-media-declarations-v2")
                .put("memberCount", 9).put("rootSha256", "b".repeat(64));
        var accepted = validator.validatePublic(root.toString(), false);
        assertThat(TrainingDatasetDefinitionValidator.multiExternalMedia(accepted)).isTrue();
        assertThat(TrainingDatasetDefinitionValidator.externalMediaAssociation(accepted)).isEmpty();
        assertThat(TrainingDatasetDefinitionValidator.pagedExternalMedia(accepted).orElseThrow().pageCount())
                .isEqualTo(2);
        var bad = root.deepCopy();
        bad.putObject("external_media_sources").put("member", "lake.raw.source");
        assertThatThrownBy(() -> validator.validatePublic(bad.toString(), false))
                .hasMessageContaining("committed in each original declaration page");
        var derived = root.deepCopy();
        derived.putObject("external_media_derivation");
        assertThatThrownBy(() -> validator.validatePublic(derived.toString(), false))
                .hasMessageContaining("ordinary inline SNAPSHOT");
        var sources = accepted.sourceSnapshots().keySet();
        var first = mediaPermission(new QualifiedTableName("lake", "raw", "source"), Optional.empty(),
                Optional.empty());
        var second = mediaPermission(new QualifiedTableName("other", "raw", "second"), Optional.empty(),
                Optional.empty());
        TrainingDatasetStatementService.requireExactMultiMediaPermissions(sources, List.of(first, second));
        assertThatThrownBy(() -> TrainingDatasetStatementService.requireExactMultiMediaPermissions(
                sources, List.of(first))).hasMessageContaining("every frozen source");
    }

    @Test
    void frozenMediaQualityBlocksPublicationOnLeakageAndBindsTheOriginalProofAndRoster() throws Exception {
        var json = (com.fasterxml.jackson.databind.node.ObjectNode) org.pangrova.common.json.CanonicalJsonMapper
                .readTree(DEFINITION.replace("MATERIALIZED", "SNAPSHOT"));
        var roster = json.putObject("external_media").putArray("members");
        for (var member : List.of("a", "b")) {
            var row = roster.addObject().put("memberId", member)
                    .put("stageId", "db33330d-3bbb-42d9-a589-59750deb31c1")
                    .put("stageRevision", "2026-01-01T00:00:00Z").put("profileName", "media")
                    .put("profileIncarnation", "f8b46f1e-d49f-4aa5-8832-72fa83f12604")
                    .put("profileRevision", 4).put("path", member + ".mp4")
                    .put("objectSha256", member.repeat(64)).put("offset", 5).put("length", 20);
            row.putObject("object").put("provider", "S3").put("scopeSha256", "c".repeat(64))
                    .put("objectKey", "stage/" + member + ".mp4").put("versionId", "v1").put("sizeBytes", 25);
        }
        var policy = json.putObject("external_media_quality").put("revision", "r1");
        policy.putArray("allowedUses").add("TRAINING").add("EVALUATION");
        policy.putObject("minimumCounts").put("TRAIN", 1).put("TEST", 1);
        var assignments = policy.putArray("assignments");
        var first = assignments.addObject().put("memberId", "a").put("groupId", "episode-1").put("split", "TRAIN");
        assignments.addObject().put("memberId", "b").put("groupId", "episode-2").put("split", "TEST");
        var permitted = validator.validate(json.toString());
        var approved = DatasetExternalMediaQualityPolicy.requirePublication(
                permitted, provedMedia(permitted), "fixture-tenant", "fixture-owner", () -> qualifiedSlices(provedMedia(permitted))).orElseThrow();
        assertThat(approved.policySha256())
                .isEqualTo(TrainingDatasetDefinitionValidator.externalMediaQualityFingerprint(permitted));
        assertThat(approved.splitCounts()).containsEntry("TRAIN", 1).containsEntry("TEST", 1);
        assertThat(approved.sliceDigestsSha256()).isEqualTo(qualifiedSlices(provedMedia(permitted))
                .sha256(provedMedia(permitted)));
        DatasetExternalMediaQualityPolicy.requireOriginalDecision(permitted, provedMedia(permitted),
                java.util.Optional.of(approved));
        var historical = new org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision(
                approved.algorithm(), approved.definitionSha256(), approved.proofRootSha256(), approved.policySha256(),
                approved.allowedUses(), approved.splitCounts(), approved.similarityEvidence());
        DatasetExternalMediaQualityPolicy.requireOriginalDecision(permitted, provedMedia(permitted),
                java.util.Optional.of(historical));
        assertThat(historical.sliceDigestsSha256()).isNull();
        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requirePublication(
                permitted, provedMedia(permitted), "fixture-tenant", "fixture-owner", () -> qualifiedSlices(provedMedia(permitted), true)))
                .hasMessageContaining("DUPLICATE_SLICE_CONTENT");
        var similarity = policy.putObject("similarityEvidence").put("modelSha256", "A".repeat(64))
                .put("reportSha256", "b".repeat(64)).put("indexGeneration", "review-1")
                .put("metric", "HAMMING_64").put("threshold", 4);
        similarity.putArray("modalities").add("IMAGE");
        var legacyCase = validator.validate(json.toString());
        assertThat(legacyCase.canonicalJson()).contains("A".repeat(64));
        var legacyProof = provedMedia(legacyCase);
        var oldReceipt = new org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision(
                approved.algorithm(), legacyCase.sha256(), legacyProof.sha256(),
                TrainingDatasetDefinitionValidator.externalMediaQualityFingerprint(legacyCase),
                approved.allowedUses(), approved.splitCounts(),
                org.pangrova.ai.control.feature.DatasetSimilarityReviewEvidence.read(similarity));
        var restoredReceipt = org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision.readStored(
                org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(oldReceipt));
        assertThat(restoredReceipt).isEqualTo(oldReceipt);
        DatasetExternalMediaQualityPolicy.requireOriginalDecision(legacyCase, legacyProof,
                java.util.Optional.of(restoredReceipt));

        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requireCanonicalSimilarityEvidence(legacyCase))
                .hasMessageContaining("lowercase SHA-256");
        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requirePublication(
                legacyCase, provedMedia(legacyCase), "fixture-tenant", "fixture-owner", TrainingDatasetDefinitionValidatorTest::unexpectedSliceRead))
                .hasMessageContaining("lowercase SHA-256");
        similarity.put("modelSha256", "a".repeat(64));
        var unbound = validator.validate(json.toString());
        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requireCanonicalSimilarityEvidence(unbound))
                .hasMessageContaining("exact retained content binding");
        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requirePublication(unbound, provedMedia(unbound),
                "fixture-tenant", "fixture-owner", TrainingDatasetDefinitionValidatorTest::unexpectedSliceRead))
                .hasMessageContaining("exact retained content binding");
        // Golden generated by independent Python UTF-8 length framing of both
        // selected byte digests, not the surrounding object digests.
        similarity.put("sourceBindingSha256", "6e2b4713cc9916ecc0dcd52a766abdf62e4c14909b3d4d28bbdb689d0431d1c9");
        var sourceBound = validator.validate(json.toString());
        var sourceProof = provedMedia(sourceBound);
        DatasetExternalMediaQualityPolicy.requireCanonicalSimilarityEvidence(sourceBound);
        var boundReceipt = DatasetExternalMediaQualityPolicy.requirePublication(sourceBound, sourceProof,
                "fixture-tenant", "fixture-owner", () -> qualifiedSlices(sourceProof)).orElseThrow();
        assertThat(boundReceipt.similarityEvidence().sourceBindingSha256())
                .isEqualTo(similarity.path("sourceBindingSha256").textValue());
        var restoredBound = org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision.readStored(
                org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(boundReceipt));
        DatasetExternalMediaQualityPolicy.requireOriginalDecision(sourceBound, sourceProof,
                java.util.Optional.of(restoredBound));
        var withoutSlices = new org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision(
                boundReceipt.algorithm(), boundReceipt.definitionSha256(), boundReceipt.proofRootSha256(),
                boundReceipt.policySha256(), boundReceipt.allowedUses(), boundReceipt.splitCounts(),
                boundReceipt.similarityEvidence());
        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requireOriginalDecision(sourceBound, sourceProof,
                java.util.Optional.of(withoutSlices))).hasMessageContaining("lacks the verified");
        similarity.put("reportSha256", "c".repeat(64));
        var changedReport = validator.validate(json.toString());
        var changedReportProof = provedMedia(changedReport);
        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requirePublication(changedReport, changedReportProof,
                "fixture-tenant", "fixture-owner", () -> qualifiedSlices(changedReportProof)))
                .hasMessageContaining("similarity evidence differs");
        similarity.put("reportSha256", "b".repeat(64));
        var changedMember = (com.fasterxml.jackson.databind.node.ObjectNode) roster.get(1);
        changedMember.put("objectSha256", "f".repeat(64));
        ((com.fasterxml.jackson.databind.node.ObjectNode) changedMember.path("object")).put("versionId", "v2");
        var transplanted = validator.validate(json.toString());
        var transplantedProof = provedMedia(transplanted);
        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requirePublication(transplanted, transplantedProof,
                "fixture-tenant", "fixture-owner", () -> qualifiedSlices(transplantedProof, false, true)))
                .hasMessageContaining("similarity evidence differs from verified retained slice bytes");
        // The source root is independently different, but identical selected
        // content may reuse an externally reviewed content result.
        assertThat(DatasetExternalMediaQualityPolicy.requirePublication(transplanted, transplantedProof,
                "fixture-tenant", "fixture-owner", () -> qualifiedSlices(transplantedProof))).isPresent();
        changedMember.put("objectSha256", "b".repeat(64));
        ((com.fasterxml.jackson.databind.node.ObjectNode) changedMember.path("object")).put("versionId", "v1");
        policy.remove("similarityEvidence");
        var last = assignments.remove(1);
        assignments.insert(0, last);
        assertThat(validator.validate(json.toString()).sha256()).isEqualTo(permitted.sha256());

        var cohort = policy.putArray("cohorts").addObject().put("id", "externally-reviewed-family")
                .put("kind", "REVIEWED_NEAR_DUPLICATE").put("evidenceSha256", "e".repeat(64));
        var nearMembers = cohort.putArray("members").add("b").add("a");
        var cross = validator.validate(json.toString());
        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requirePublication(cross, provedMedia(cross), "fixture-tenant", "fixture-owner", TrainingDatasetDefinitionValidatorTest::unexpectedSliceRead))
                .hasMessageContaining("CROSS_SPLIT_COHORT");
        nearMembers.remove(0);
        nearMembers.add("b");
        assertThat(validator.validate(json.toString()).sha256()).isEqualTo(cross.sha256());
        nearMembers.set(0, com.fasterxml.jackson.databind.node.TextNode.valueOf("different-candidate"));
        assertThatThrownBy(() -> validator.validate(json.toString())).hasMessageContaining("exact roster");
        policy.remove("cohorts");
        assertThat(validator.validate(json.toString()).sha256()).isEqualTo(permitted.sha256());

        first.put("groupId", "episode-2");
        var invalid = validator.validate(json.toString());
        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requirePublication(invalid, provedMedia(invalid), "fixture-tenant", "fixture-owner", TrainingDatasetDefinitionValidatorTest::unexpectedSliceRead))
                .hasMessageContaining("CROSS_SPLIT_GROUP");
        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requirePublication(invalid, provedMedia(permitted), "fixture-tenant", "fixture-owner", TrainingDatasetDefinitionValidatorTest::unexpectedSliceRead))
                .hasMessageContaining("immutable Dataset definition");
        assignments.remove(0);
        assertThatThrownBy(() -> validator.validate(json.toString())).hasMessageContaining("exact roster");
    }

    @Test
    void producerAttestedValidationBindsActualDecodedMemberBytesAndRejectsBeforePublication() throws Exception {
        var json = (com.fasterxml.jackson.databind.node.ObjectNode) org.pangrova.common.json.CanonicalJsonMapper
                .readTree(DEFINITION.replace("MATERIALIZED", "SNAPSHOT"));
        byte[] image = validPng();
        byte[] damaged = java.util.Arrays.copyOf(image, 6);
        assertThat(decodesImage(image)).isTrue();
        assertThat(decodesImage(damaged)).isFalse();
        var roster = json.putObject("external_media").putArray("members");
        var digest = Sha256Digests.sha256Hex(image);
        var row = roster.addObject().put("memberId", "image").put("stageId", "db33330d-3bbb-42d9-a589-59750deb31c1")
                .put("stageRevision", "2026-01-01T00:00:00Z").put("profileName", "media")
                .put("profileIncarnation", "f8b46f1e-d49f-4aa5-8832-72fa83f12604").put("profileRevision", 4)
                .put("path", "image.png").put("objectSha256", digest).put("offset", 0).put("length", image.length);
        row.putObject("object").put("provider", "S3").put("scopeSha256", "c".repeat(64))
                .put("objectKey", "stage/image.png").put("versionId", "proved-v1").put("sizeBytes", image.length);
        var policy = json.putObject("external_media_quality").put("revision", "external-valid");
        policy.putArray("allowedUses").add("TRAINING");
        policy.putObject("minimumCounts").put("TRAIN", 1);
        policy.putArray("assignments").addObject().put("memberId", "image").put("groupId", "original").put("split", "TRAIN");
        var producer = org.pangrova.governance.api.quality.FrozenMediaValidatorReport.producerIdentity(
                "fixture-tenant", "fixture-owner");
        var thresholds = new org.pangrova.governance.api.quality.FrozenMediaValidatorReport.Thresholds(
                1_000_000, 1_000_000, 0, 0, 0, 1, 1, 0, 0);
        var member = validationObservation(digest, decodesImage(image), true, true);
        var report = externalReport(producer, thresholds, member);
        policy.set("validatorEvidence", org.pangrova.common.json.CanonicalJsonMapper.readTree(
                org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(report)));
        var definition = validator.validate(json.toString());
        var proof = provedMedia(definition);
        DatasetExternalMediaQualityPolicy.requireValidatorProducer(definition, "fixture-tenant", "fixture-owner");
        var passing = DatasetExternalMediaQualityPolicy.requirePublication(definition, proof, "fixture-tenant", "fixture-owner",
                () -> DatasetMediaSliceDigests.verify(proof, (item, window) -> {
                    throw new AssertionError("Full member already has the original digest");
                })).orElseThrow();
        assertThat(passing.policySha256()).isEqualTo(
                TrainingDatasetDefinitionValidator.externalMediaQualityFingerprint(definition));
        assertThat(passing.proofRootSha256()).isEqualTo(proof.sha256());
        DatasetExternalMediaQualityPolicy.requireOriginalDecision(definition, proof, Optional.of(passing));
        var missingVerifiedRoster = new org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision(
                passing.algorithm(), passing.definitionSha256(), passing.proofRootSha256(), passing.policySha256(),
                passing.allowedUses(), passing.splitCounts(), passing.similarityEvidence());
        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requireOriginalDecision(
                definition, proof, Optional.of(missingVerifiedRoster))).hasMessageContaining("lacks the verified");
        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requirePublication(definition, proof, "fixture-tenant", "foreign",
                TrainingDatasetDefinitionValidatorTest::unexpectedSliceRead)).hasMessageContaining("original Dataset owner");

        String damagedDigest = Sha256Digests.sha256Hex(damaged);
        row.put("objectSha256", damagedDigest).put("length", damaged.length);
        ((com.fasterxml.jackson.databind.node.ObjectNode) row.path("object")).put("sizeBytes", damaged.length);
        var invalid = externalReport(producer, thresholds, validationObservation(
                damagedDigest, decodesImage(damaged), false, false));
        policy.set("validatorEvidence", org.pangrova.common.json.CanonicalJsonMapper.readTree(
                org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(invalid)));
        var blocked = validator.validate(json.toString());
        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requirePublication(blocked, provedMedia(blocked),
                "fixture-tenant", "fixture-owner", TrainingDatasetDefinitionValidatorTest::unexpectedSliceRead))
                .hasMessageContaining("INVALID_MEDIA").hasMessageContaining("DISALLOWED_SOURCE")
                .hasMessageContaining("CONFLICTING_LABEL");
        row.put("objectSha256", digest).put("length", image.length);
        ((com.fasterxml.jackson.databind.node.ObjectNode) row.path("object")).put("sizeBytes", image.length);
        var mismatched = externalReport(producer, thresholds,
                validationObservation(damagedDigest, true, true, true));
        policy.set("validatorEvidence", org.pangrova.common.json.CanonicalJsonMapper.readTree(
                org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(mismatched)));
        var inconsistent = validator.validate(json.toString());
        var inconsistentProof = provedMedia(inconsistent);
        assertThatThrownBy(() -> DatasetExternalMediaQualityPolicy.requirePublication(
                inconsistent, inconsistentProof, "fixture-tenant", "fixture-owner",
                () -> DatasetMediaSliceDigests.verify(inconsistentProof, (item, window) -> {
                    throw new AssertionError("Full member already has the original digest");
                }))).hasMessageContaining("verified retained slice bytes");
    }

    private static org.pangrova.governance.api.quality.FrozenMediaValidatorReport.Observation
            validationObservation(String digest, boolean valid, boolean allowed, boolean consistent) {
        return new org.pangrova.governance.api.quality.FrozenMediaValidatorReport.Observation(
                "image", digest, valid, allowed, consistent, 2, 2, 0, 0, 0,
                "image", "fixture", "NOT_APPLICABLE", "NOT_APPLICABLE");
    }

    private static org.pangrova.governance.api.quality.FrozenMediaValidatorReport externalReport(String producer,
            org.pangrova.governance.api.quality.FrozenMediaValidatorReport.Thresholds thresholds,
            org.pangrova.governance.api.quality.FrozenMediaValidatorReport.Observation member) {
        var validatorDigest = Sha256Digests.sha256Hex("ImageIO fixture");
        var members = List.of(member);
        return new org.pangrova.governance.api.quality.FrozenMediaValidatorReport(producer, validatorDigest,
                org.pangrova.governance.api.quality.FrozenMediaValidatorReport.fingerprint(
                        producer, validatorDigest, thresholds, members), thresholds, members);
    }

    private static byte[] validPng() throws java.io.IOException {
        var image = new java.awt.image.BufferedImage(4, 4, java.awt.image.BufferedImage.TYPE_INT_RGB);
        image.setRGB(0, 0, 0xff0000);
        try (var output = new java.io.ByteArrayOutputStream()) {
            if (!javax.imageio.ImageIO.write(image, "PNG", output)) throw new AssertionError("PNG codec unavailable");
            return output.toByteArray();
        }
    }

    private static boolean decodesImage(byte[] bytes) {
        try {
            return javax.imageio.ImageIO.read(new java.io.ByteArrayInputStream(bytes)) != null;
        } catch (java.io.IOException invalid) {
            return false;
        }
    }

    private static DatasetMediaSliceDigests unexpectedSliceRead() {
        throw new AssertionError("Unqualified publication must not read slices");
    }

    private static DatasetMediaSliceDigests qualifiedSlices(
            org.pangrova.ai.control.feature.DatasetExternalMediaManifest proof) {
        return qualifiedSlices(proof, false);
    }

    private static DatasetMediaSliceDigests qualifiedSlices(
            org.pangrova.ai.control.feature.DatasetExternalMediaManifest proof, boolean duplicate) {
        return qualifiedSlices(proof, duplicate, false);
    }

    private static DatasetMediaSliceDigests qualifiedSlices(
            org.pangrova.ai.control.feature.DatasetExternalMediaManifest proof, boolean duplicate, boolean changed) {
        return DatasetMediaSliceDigests.verify(proof, (member, window) -> {
            byte[] bytes = new byte[window.length()];
            char value = duplicate ? 'a' : member.memberId().charAt(0);
            java.util.Arrays.fill(bytes, (byte) (changed && value == 'b' ? 'z' : value));
            var challenge = new org.pangrova.file.api.access.StageObjectRetention.Challenge(
                    member.object(), member.objectSha256(), proof.retainThrough().toEpochMilli());
            return new org.pangrova.file.api.access.StageObjectRetention.JoinedWindow(challenge, window, bytes,
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes));
        });
    }

    private static org.pangrova.ai.control.feature.DatasetExternalMediaManifest provedMedia(
            TrainingDatasetDefinitionValidator.Definition definition) {
        var declaration = TrainingDatasetDefinitionValidator.externalMedia(definition).orElseThrow();
        return new org.pangrova.ai.control.feature.DatasetExternalMediaManifest(definition.sha256(),
                definition.retentionUntil(), declaration.members().stream().map(member ->
                        member.prove(member.object(), member.objectSha256(), definition.retentionUntil())).toList());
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
    void newMultiSourceEvidenceBindsTheExactVectorWithoutRewritingAnOldDefinition() throws Exception {
        var mapper = org.pangrova.common.json.JsonMapperFactory.shared();
        var old = DEFINITION.replace("\"lake.raw.source\":\"42\"",
                "\"other.raw.second\":\"7\",\"lake.raw.source\":\"42\"")
                .replace("[\"lake.raw.source\"]", "[\"lake.raw.source\",\"other.raw.second\"]")
                .replace("MATERIALIZED", "SNAPSHOT");
        var historical = validator.validatePublic(old, false);
        assertThatThrownBy(() -> validator.requireProducerSourceConsistency(historical))
                .hasMessageContaining("requires producer source consistency evidence");
        validator.requireProducerSourceConsistency(validator.validate(DEFINITION));
        var submitted = (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(old);
        var evidence = org.pangrova.ai.control.feature.DatasetSourceConsistencyEvidence.reference(
                submitted.path("source_snapshots"), "b".repeat(64));
        submitted.set("source_consistency", evidence);
        var admitted = validator.validatePublic(submitted.toString(), false);
        validator.requireProducerSourceConsistency(admitted);
        assertThat(admitted.sha256()).isNotEqualTo(historical.sha256());
        assertThat(validator.validatePublic(old, false)).isEqualTo(historical);
        var reordered = submitted.deepCopy();
        reordered.putObject("source_snapshots").put("lake.raw.source", "42").put("other.raw.second", "7");
        assertThat(validator.validatePublic(reordered.toString(), false)).isEqualTo(admitted);
        reordered.putObject("source_snapshots").put("lake.raw.source", "43").put("other.raw.second", "7");
        assertThatThrownBy(() -> validator.validatePublic(reordered.toString(), false))
                .hasMessageContaining("differs from the exact source vector");
        assertThatThrownBy(() -> validator.validatePublic(admitted.canonicalJson().replace(
                "\"source_consistency\":", "\"source_consistency\":null,\"source_consistency\":"), false))
                .hasMessageContaining("strict JSON");
        evidence.put("kind", "GLOBAL_COMMIT");
        assertThatThrownBy(() -> validator.validatePublic(submitted.toString(), false))
                .hasMessageContaining("Invalid producer source consistency evidence");
    }

    @Test
    void retainedSingletonPreservesTheExactManagedBlobRowContract() {
        var blob = DEFINITION.replace("MATERIALIZED", "SNAPSHOT")
                .replace("VARCHAR", "ROW(data VARBINARY, uri VARCHAR)");
        assertThat(validator.validate(blob).schemaJson()).contains("ROW(data VARBINARY, uri VARCHAR)");
        assertThatThrownBy(() -> validator.validate(blob.replace("SNAPSHOT", "MATERIALIZED")))
                .hasMessageContaining("Unsupported phase-one Training Dataset scalar");
        assertThatThrownBy(() -> validator.validate(blob.replace("data VARBINARY", "data BIGINT")))
                .hasMessageContaining("Unsupported phase-one Training Dataset scalar");

        var nullable = io.substrait.proto.Type.Nullability.NULLABILITY_NULLABLE;
        var blobRow = io.substrait.proto.Type.Struct.newBuilder().setNullability(nullable)
                .addTypes(io.substrait.proto.Type.newBuilder().setBinary(
                        io.substrait.proto.Type.Binary.newBuilder().setNullability(nullable)))
                .addTypes(io.substrait.proto.Type.newBuilder().setString(
                        io.substrait.proto.Type.String.newBuilder().setNullability(nullable)));
        var schema = io.substrait.proto.NamedStruct.newBuilder().addNames("payload").addNames("data").addNames("uri")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder()
                        .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(io.substrait.proto.Type.newBuilder().setStruct(blobRow))).build();
        TrainingDatasetDefinitionValidator.requireManagedBlobRow(schema, 0);
        var snapshot = validator.validate(blob.replace("SELECT id,label", "SELECT payload")
                .replace("\"id\":\"BIGINT\",\"label\":", "\"payload\":"));
        var compiledSchema = validator.verifyCompiled(snapshot, blobProjection(schema));
        assertThat(compiledSchema.sha256()).isEqualTo(Sha256Digests.sha256Hex(schema.toByteArray()));
        var wrongChildName = schema.toBuilder().setNames(1, "other").build();
        assertThatThrownBy(() -> validator.verifyCompiled(snapshot, blobProjection(wrongChildName)))
                .hasMessageContaining("exact data/uri ROW layout");
        assertThatThrownBy(() -> TrainingDatasetDefinitionValidator.requireManagedBlobRow(
                schema.toBuilder().setStruct(schema.getStruct().toBuilder().setTypes(0,
                        io.substrait.proto.Type.newBuilder().setStruct(blobRow.clearTypes()))).build(), 0))
                .hasMessageContaining("exact data/uri ROW layout");
    }

    @Test
    void arraysPreservePhysicalElementTypesDepthAndNullability() {
        var nullable = io.substrait.proto.Type.Nullability.NULLABILITY_NULLABLE;
        var required = io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED;
        var leaf = io.substrait.proto.Type.newBuilder().setI64(
                io.substrait.proto.Type.I64.newBuilder().setNullability(nullable)).build();
        var array = io.substrait.proto.Type.newBuilder().setList(io.substrait.proto.Type.List.newBuilder()
                .setNullability(required).setType(leaf)).build();
        var nested = io.substrait.proto.Type.newBuilder().setList(io.substrait.proto.Type.List.newBuilder()
                .setNullability(nullable).setType(array)).build();
        var schema = io.substrait.proto.NamedStruct.newBuilder().addNames("payload")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder().setNullability(required).addTypes(nested))
                .build();
        var definition = validator.validate(DEFINITION.replace("id,label", "payload")
                .replace("\"id\":\"BIGINT\",\"label\":\"VARCHAR\"", "\"payload\":\"ARRAY(ARRAY(BIGINT))\""));
        var physical = validator.verifyCompiled(definition, projection(schema, "ARRAY(ARRAY(BIGINT))"));
        assertThat(java.util.Base64.getDecoder().decode(physical.base64())).isEqualTo(schema.toByteArray());
        assertThat(physical.sha256()).isEqualTo(Sha256Digests.sha256Hex(schema.toByteArray()));

        var wrongDepth = schema.toBuilder().setStruct(schema.getStruct().toBuilder().setTypes(0, array)).build();
        assertThatThrownBy(() -> validator.verifyCompiled(definition, projection(wrongDepth, "ARRAY(ARRAY(BIGINT))")))
                .hasMessageContaining("declared nested column differs");
        assertThatThrownBy(() -> validator.verifyCompiled(definition, projection(schema, "ARRAY(ARRAY(VARCHAR))")))
                .hasMessageContaining("declared nested column differs");
    }

    @Test
    void arrayOfStructRequiresExactCompiledFieldNamesOrderAndPhysicalSchema() {
        var nullable = io.substrait.proto.Type.Nullability.NULLABILITY_NULLABLE;
        var required = io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED;
        var timestamp = io.substrait.proto.Type.newBuilder().setI64(
                io.substrait.proto.Type.I64.newBuilder().setNullability(required));
        var confidence = io.substrait.proto.Type.newBuilder().setFp64(
                io.substrait.proto.Type.FP64.newBuilder().setNullability(nullable));
        var row = io.substrait.proto.Type.newBuilder().setStruct(io.substrait.proto.Type.Struct.newBuilder()
                .setNullability(nullable).addTypes(timestamp).addTypes(confidence));
        var elements = io.substrait.proto.Type.newBuilder().setList(io.substrait.proto.Type.List.newBuilder()
                .setNullability(nullable).setType(row));
        var canonical = io.substrait.proto.NamedStruct.newBuilder()
                .addAllNames(List.of("payload", "time_ns", "confidence"))
                .setStruct(io.substrait.proto.Type.Struct.newBuilder().setNullability(required).addTypes(elements))
                .build();
        var declared = "ARRAY(STRUCT(time_ns BIGINT, confidence DOUBLE))";
        var definition = validator.validate(DEFINITION.replace("id,label", "payload")
                .replace("\"id\":\"BIGINT\",\"label\":\"VARCHAR\"", "\"payload\":\"" + declared + "\""));
        var physical = validator.verifyCompiled(definition, projection(canonical, declared));
        assertThat(physical.sha256()).isEqualTo(Sha256Digests.sha256Hex(canonical.toByteArray()));

        var renamed = canonical.toBuilder().setNames(2, "score").build();
        assertThatThrownBy(() -> validator.verifyCompiled(definition, projection(renamed, declared)))
                .hasMessageContaining("declared nested column differs");
        assertThatThrownBy(() -> validator.verifyCompiled(definition,
                projection(canonical, "ARRAY(STRUCT(confidence DOUBLE, time_ns BIGINT))")))
                .hasMessageContaining("declared nested column differs");
    }

    @Test
    void nestedTypesRefuseFileManagedBlobLookalikesAndExcessiveDepthBeforePlanning() {
        for (String forbidden : List.of("ARRAY(FILE)", "ARRAY(FILE MANAGED)", "STRUCT(payload FILE)",
                "STRUCT(a BIGINT, a DOUBLE)", "STRUCT(data VARBINARY, uri VARCHAR)",
                "ARRAY(STRUCT(data VARBINARY, uri VARCHAR))", "ARRAY(VARCHAR(64))",
                "ARRAY(".repeat(9) + "BIGINT" + ")".repeat(9))) {
            assertThatThrownBy(() -> validator.validate(DEFINITION.replace("VARCHAR", forbidden)))
                    .hasMessageContaining("ARRAY");
        }
    }

    @Test
    void fixedTensorIsBoundToTheExactOriginalBinaryProjectionAndBoundedShape() {
        String fixture = DEFINITION.replace("id,label", "payload").replace("MATERIALIZED", "SNAPSHOT")
                .replace("\"id\":\"BIGINT\",\"label\":\"VARCHAR\"", "\"payload\":\"VARBINARY\"")
                .replace("\"lineage\":", """
                        "tensor_columns":{"payload":{"dtype":"float32","shape":[2,3],
                        "axes":["height","width"],"byte_order":"big","unit":"mm"}},"lineage":
                        """);
        var definition = validator.validate(fixture);
        var required = io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED;
        var binary = io.substrait.proto.Type.newBuilder().setBinary(
                io.substrait.proto.Type.Binary.newBuilder().setNullability(required));
        var schema = io.substrait.proto.NamedStruct.newBuilder().addNames("payload")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder().setNullability(required).addTypes(binary))
                .build();
        var bound = validator.verifyCompiled(definition, projection(schema, "VARBINARY"));
        assertThat(bound.sha256()).isEqualTo(Sha256Digests.sha256Hex(schema.toByteArray()));
        var changed = validator.validate(fixture.replace("\"big\"", "\"little\""));
        assertThat(changed.sha256()).isNotEqualTo(definition.sha256());
        var wrong = schema.toBuilder().setStruct(schema.getStruct().toBuilder().setTypes(0,
                io.substrait.proto.Type.newBuilder().setI64(
                        io.substrait.proto.Type.I64.newBuilder().setNullability(required)))).build();
        assertThatThrownBy(() -> validator.verifyCompiled(definition, projection(wrong, "VARBINARY")))
                .hasMessageContaining("binary type");
        assertThatThrownBy(() -> validator.validate(fixture.replace("[2,3]", "[16777216,16777216]")))
                .hasMessageContaining("Invalid fixed Tensor");
        assertThatThrownBy(() -> validator.validate(fixture.replace("\"height\",\"width\"", "\"x\",\"x\"")))
                .hasMessageContaining("Invalid fixed Tensor");
        assertThatThrownBy(() -> validator.validate(fixture.replace("VARBINARY", "VARCHAR")))
                .hasMessageContaining("requires declared VARBINARY");
        assertThatThrownBy(() -> validator.validate(fixture.replace("SNAPSHOT", "MATERIALIZED")))
                .hasMessageContaining("SNAPSHOT Dataset contract");
        assertThat(validator.validate(fixture.replace("[2,3]", "[0,3]")).sha256())
                .isNotEqualTo(definition.sha256());
    }

    @Test
    void canonicalVectorSnapshotPreservesItsExactNativeResultContract() {
        String fixture = DEFINITION.replace("id,label", "payload").replace("MATERIALIZED", "SNAPSHOT")
                .replace("\"id\":\"BIGINT\",\"label\":\"VARCHAR\"", "\"payload\":\"VECTOR(3)\"");
        var definition = validator.validatePublic(fixture, false);
        var vector = org.pangrova.protocol.type.VectorLogicalType.create(3);
        var schema = vectorSchema(vector.getSubstraitType());
        assertThat(validator.verifyCompiled(definition, vectorProjection(schema, vector.getCanonicalSql(), vector))
                .sha256()).isEqualTo(Sha256Digests.sha256Hex(schema.toByteArray()));
        var nullableElements = org.pangrova.protocol.type.VectorLogicalType.create(3,
                org.pangrova.protocol.type.VectorLogicalType.FLOAT32, false, true);
        var alternate = vectorSchema(nullableElements.getSubstraitType());
        assertThat(validator.verifyCompiled(definition, vectorProjection(alternate,
                nullableElements.getCanonicalSql(), nullableElements)).sha256())
                .isEqualTo(Sha256Digests.sha256Hex(alternate.toByteArray()));
        var wrongDimension = org.pangrova.protocol.type.VectorLogicalType.create(4);
        var differentPrecision = org.pangrova.protocol.type.VectorLogicalType.create(3,
                org.pangrova.protocol.type.VectorLogicalType.FLOAT64, true, false);
        // Physical LIST alone cannot distinguish VECTOR dimensions or prove
        // the logical type. A planner label without a matching result descriptor is insufficient.
        for (var invalid : List.of(
                projection(schema, "VECTOR(3)"),
                vectorProjection(schema, "ARRAY(FLOAT)", vector),
                vectorProjection(schema, "VECTOR(3)", wrongDimension),
                vectorProjection(schema, "VECTOR(3)", differentPrecision),
                vectorProjection(alternate, "VECTOR(3)", vector))) {
            assertThatThrownBy(() -> validator.verifyCompiled(definition, invalid))
                    .hasMessageContaining("not an admitted Native export");
        }
        var doubleDef = validator.validatePublic(fixture.replace("VECTOR(3)", "VECTOR(3,DOUBLE)"), false);
        var doubleSchema = vectorSchema(differentPrecision.getSubstraitType());
        assertThat(validator.verifyCompiled(doubleDef,
                vectorProjection(doubleSchema, differentPrecision.getCanonicalSql(), differentPrecision)).sha256())
                .isEqualTo(Sha256Digests.sha256Hex(doubleSchema.toByteArray()));
        assertThatThrownBy(() -> validator.verifyCompiled(doubleDef, vectorProjection(schema, "VECTOR(3,DOUBLE)", vector)))
                .hasMessageContaining("not an admitted Native export");
        for (String invalid : List.of("VECTOR(0)", "VECTOR(65536)", "VECTOR(3,COSINE)", "VECTOR(3, DOUBLE)")) {
            assertThatThrownBy(() -> validator.validatePublic(fixture.replace("VECTOR(3)", invalid), false))
                    .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
        }
        assertThatThrownBy(() -> validator.validatePublic(fixture.replace("SNAPSHOT", "MATERIALIZED"), true))
                .hasMessageContaining("singleton SNAPSHOT");
    }

    @Test
    void preparesOnlyQualifiedSingletonTypedTerminalAndKeepsPublicVectorMaterializationClosed() throws Exception {
        var vector = org.pangrova.protocol.type.VectorLogicalType.create(3);
        var physical = vectorSchema(vector.getSubstraitType());
        var relation = vectorProjection(physical, vector.getCanonicalSql(), vector);
        var types = DurableTabularExportPlanner.typedOutputColumns(relation, physical, true);
        assertThat(types).containsExactly(relation.stageGraph().stages().get(0).resultColumnTypes().get(0));
        assertThatThrownBy(() -> DurableTabularExportPlanner.typedOutputColumns(relation, physical, false))
                .hasMessageContaining("qualified original singleton");
        assertThatThrownBy(() -> DurableTabularExportPlanner.typedOutputColumns(
                projection(physical, "VECTOR(3)"), physical, true))
                .hasMessageContaining("original compiled declaration");
        assertThatThrownBy(() -> DurableTabularExportPlanner.typedOutputColumns(
                vectorProjection(physical, "VECTOR(4)", vector), physical, true))
                .hasMessageContaining("original compiled declaration");
        var export = org.pangrova.planner.generation.TabularExportPlanBuilder.build(relation.planBytes(), types);
        var sink = org.pangrova.protocol.v2.OperatorBinding.newBuilder().setPlanNodeId(export.planNodeId())
                .setCapability(export.capability()).setOutputArtifact(org.pangrova.protocol.v2.ArtifactWriteBinding
                        .newBuilder().setTabularOutputSchema(physical).addAllTabularOutputLogicalTypes(types)
                        .setTabularOutputCohort(org.pangrova.protocol.v2.TabularOutputCohort
                                .TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1)).build();
        var graph = FeatureExportStageGraph.prepare(relation.stageGraph(), "typed-test", "lake.raw.source",
                List.of(), sink, 2, Optional.empty(), Optional.empty());
        var terminal = graph.graph().requireStage(0);
        var bindings = org.pangrova.protocol.v2.OperatorBindingSet.parseFrom(terminal.bindingSetBytes());
        assertThat(bindings.getBindingsList()).containsExactly(sink);
        var detail = io.substrait.proto.Plan.parseFrom(terminal.planBytes()).getRelations(0).getRoot()
                .getInput().getExtensionSingle().getDetail().unpack(org.pangrova.protocol.v2.RelationDetailEnvelope.class);
        assertThat(detail.getArtifactBuild().getInvocation().getCapability()).isEqualTo(export.capability());
        assertThat(graph.pages()).hasSize(1);
        var invalid = sink.toBuilder().setCapability(
                org.pangrova.protocol.capability.BuiltInCapabilityCatalog.tabularExportPlanRef()).build();
        assertThatThrownBy(() -> FeatureExportStageGraph.prepare(relation.stageGraph(), "typed-test",
                "lake.raw.source", List.of(), invalid, 2, Optional.empty(), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void onlyIndependentTypedRoleAndGeneratedOwnerAdmitPublicMaterializedVector() {
        String fixture = DEFINITION.replace("id,label", "payload")
                .replace("\"id\":\"BIGINT\",\"label\":\"VARCHAR\"", "\"payload\":\"VECTOR(3)\"");
        var configured = new TrainingDatasetDefinitionValidator(true);
        assertThat(configured.validatePublic(fixture, false, true).strategy())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadStrategy.MATERIALIZED);
        assertThatThrownBy(() -> configured.validatePublic(fixture, true, false))
                .hasMessageContaining("singleton SNAPSHOT");
        assertThatThrownBy(() -> new TrainingDatasetDefinitionValidator(false).validatePublic(fixture, true, true))
                .hasMessageContaining("singleton SNAPSHOT");
        assertThatThrownBy(() -> configured.validatePublic(fixture.replace("VECTOR(3)", "VECTOR(0)"), false, true))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
        assertThatThrownBy(() -> configured.validate(fixture)).hasMessageContaining("singleton SNAPSHOT");
    }

    @Test
    void observedTypedCandidateCannotBecomePublicOrChangeItsImmutableDefinition() {
        String fixture = DEFINITION.replace("id,label", "payload")
                .replace("\"id\":\"BIGINT\",\"label\":\"VARCHAR\"", "\"payload\":\"VECTOR(3)\"");
        var configured = new TrainingDatasetDefinitionValidator(true);
        String inventory = "a".repeat(64);
        var enrolled = configured.enrollTypedMaterializedQualification(fixture, inventory);
        assertThat(configured.restoreTypedMaterializedQualification(stored(enrolled, enrolled.canonicalJson())))
                .isEqualTo(enrolled);
        assertThat(org.pangrova.ai.control.feature.DatasetTypedMaterializedQualification.inventory(
                enrolled.canonicalJson())).contains(inventory);
        assertThatThrownBy(() -> configured.validatePublic(enrolled.canonicalJson(), false, true))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
        assertThatThrownBy(() -> configured.restoreTypedMaterializedQualification(stored(enrolled,
                enrolled.canonicalJson().replace(inventory, "b".repeat(64)))))
                .hasMessageContaining("immutable definition");
        assertThatThrownBy(() -> configured.enrollTypedMaterializedQualification(fixture, "A".repeat(64)))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
        assertThatThrownBy(() -> configured.enrollTypedMaterializedQualification(DEFINITION, inventory))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
        assertThatThrownBy(() -> validator.enrollTypedMaterializedQualification(fixture, inventory))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
    }

    @Test
    void independentTypedTargetMarkerIsServerOwnedAndImmutable() {
        String fixture = DEFINITION.replace("id,label", "payload")
                .replace("\"id\":\"BIGINT\",\"label\":\"VARCHAR\"", "\"payload\":\"VECTOR(3)\"");
        var configured = new TrainingDatasetDefinitionValidator(true);
        String binding = "a".repeat(64);
        var original = configured.validatePublic(fixture, false, true);
        var enrolled = configured.enrollIndependentTypedS3Target(original, binding);
        assertThat(configured.restoreIndependentTypedS3Target(stored(enrolled, enrolled.canonicalJson())))
                .isEqualTo(enrolled);
        assertThat(org.pangrova.ai.control.feature.DatasetTypedMaterializedQualification.independentS3Target(
                original.canonicalJson())).isEmpty();
        assertThatThrownBy(() -> configured.validatePublic(enrolled.canonicalJson(), false, true))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
        assertThatThrownBy(() -> configured.restoreIndependentTypedS3Target(stored(enrolled,
                enrolled.canonicalJson().replace(binding, "b".repeat(64)))))
                .hasMessageContaining("frozen digest");
        assertThatThrownBy(() -> configured.enrollIndependentTypedS3Target(
                configured.enrollTypedMaterializedQualification(fixture, binding), binding))
                .hasMessageContaining("original singleton");
    }

    @Test
    void independentOssTypedTargetHasDistinctImmutableProviderMarker() {
        String fixture = DEFINITION.replace("id,label", "payload")
                .replace("\"id\":\"BIGINT\",\"label\":\"VARCHAR\"", "\"payload\":\"VECTOR(3)\"");
        var configured = new TrainingDatasetDefinitionValidator(true);
        String binding = "a".repeat(64);
        var base = configured.validatePublic(fixture, false, true);
        var enrolled = configured.enrollIndependentTypedTarget(base, binding, true);
        assertThat(configured.restoreIndependentTypedTarget(stored(enrolled, enrolled.canonicalJson())))
                .isEqualTo(enrolled);
        var marker = org.pangrova.ai.control.feature.DatasetTypedMaterializedQualification.independentTarget(
                enrolled.canonicalJson()).orElseThrow();
        assertThat(marker.oss()).isTrue();
        assertThat(marker.binding()).isEqualTo(binding);
        assertThatThrownBy(() -> configured.validatePublic(enrolled.canonicalJson(), false, true))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
        assertThatThrownBy(() -> configured.enrollIndependentTypedTarget(enrolled, binding, false))
                .hasMessageContaining("original singleton");
    }

    @Test
    void physicalOssSourceTypedDeclarationNeedsItsIndependentRoleNotModelConfiguration() {
        String fixture = DEFINITION.replace("id,label", "payload")
                .replace("\"id\":\"BIGINT\",\"label\":\"VARCHAR\"", "\"payload\":\"VECTOR(3)\"");
        var physical = new TrainingDatasetDefinitionValidator(false);
        assertThatThrownBy(() -> physical.validatePublic(fixture, false, true))
                .hasMessageContaining("singleton SNAPSHOT");
        var definition = physical.validatePublic(fixture, false, true, true);
        var enrolled = physical.enrollIndependentTypedTarget(definition, "a".repeat(64), false, true);
        var marker = org.pangrova.ai.control.feature.DatasetTypedMaterializedQualification.independentTarget(
                enrolled.canonicalJson()).orElseThrow();
        assertThat(marker.ossSource()).isTrue();
        assertThat(marker.oss()).isFalse();
        assertThat(physical.restoreIndependentTypedTarget(stored(enrolled, enrolled.canonicalJson())))
                .isEqualTo(enrolled);
        assertThatThrownBy(() -> physical.validatePublic(enrolled.canonicalJson(), false, true, true))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
    }

    private static io.substrait.proto.NamedStruct vectorSchema(io.substrait.proto.Type physicalType) {
        return io.substrait.proto.NamedStruct.newBuilder().addNames("payload")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder()
                        .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED).addTypes(physicalType))
                .build();
    }

    private static AuthorizedRelation vectorProjection(io.substrait.proto.NamedStruct schema, String type,
            org.pangrova.protocol.v2.LogicalType logical) {
        return projection(schema, type, List.of(org.pangrova.protocol.v2.ResultColumnLogicalType.newBuilder()
                .setColumnIndex(0).setLogicalType(logical).build()));
    }

    @Test
    void variableTensorDefinitionBindsOriginalShapeAndUnits() throws Exception {
        String fixture = DEFINITION.replace("id,label", "payload,dims").replace("MATERIALIZED", "SNAPSHOT")
                .replace("\"id\":\"BIGINT\",\"label\":\"VARCHAR\"", """
                        "payload":"VARBINARY","dims":"ARRAY(INTEGER)" """)
                .replace("\"lineage\":", """
                        "variable_tensor_columns":{"payload":{"dtype":"int16","shape_column":"dims",
                        "axes":["height","width"],"byte_order":"big","unit":"mm"}},"lineage":
                        """);
        var definition = validator.validate(fixture);
        var root = org.pangrova.common.json.CanonicalJsonMapper.readTree(definition.canonicalJson());
        assertThat(TrainingDatasetVariableTensorLayout.read(root)).containsExactly(
                new TrainingDatasetVariableTensorLayout("payload", "dims", "int16",
                        List.of("height", "width"), "big", "mm"));
        assertThat(validator.validate(fixture.replace("\"mm\"", "\"cm\"")).sha256())
                .isNotEqualTo(definition.sha256());
        for (String invalid : List.of(fixture.replace("ARRAY(INTEGER)", "ARRAY(BIGINT)"),
                fixture.replace("\"shape_column\":\"dims\"", "\"shape_column\":\"payload\""),
                fixture.replace("\"height\",\"width\"", "\"height\",\"height\""),
                fixture.replace("SNAPSHOT", "MATERIALIZED"))) {
            assertThatThrownBy(() -> validator.validate(invalid)).isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
        }
    }

    private static AuthorizedRelation blobProjection(io.substrait.proto.NamedStruct schema) {
        return projection(schema, "ROW");
    }

    private static AuthorizedRelation projection(io.substrait.proto.NamedStruct schema, String type) {
        return projection(schema, type, List.of());
    }

    private static AuthorizedRelation projection(io.substrait.proto.NamedStruct schema, String type,
            List<org.pangrova.protocol.v2.ResultColumnLogicalType> logicalTypes) {
        var table = new QualifiedTableName("lake", "raw", "source");
        var read = io.substrait.proto.Rel.newBuilder().setRead(io.substrait.proto.ReadRel.newBuilder()
                .setBaseSchema(schema).setNamedTable(io.substrait.proto.ReadRel.NamedTable.newBuilder()
                        .addNames(table.catalog()).addNames(table.schema()).addNames(table.table()))).build();
        var plan = io.substrait.proto.Plan.newBuilder().addRelations(io.substrait.proto.PlanRel.newBuilder()
                .setRoot(io.substrait.proto.RelRoot.newBuilder().setInput(read).addAllNames(schema.getNamesList())))
                .build();
        var columns = List.of("payload");
        var source = new SplitSourceDescriptor(PlanningRelationAuthority.physical(table),
                Constraint.EMPTY, columns, Optional.empty());
        var stage = new AuthorizedStageGraph.SerializedStage(0, 1, "OUTPUT",
                new SerializedPlanFragment(plan.toByteArray(), List.of(), List.of()),
                List.of(source), columns, List.of(), logicalTypes, 0, 0);
        var graph = new AuthorizedStageGraph(StageTerminalPurpose.RELATIONAL_EXPORT, List.of(stage), List.of());
        return new AuthorizedRelation(plan.toByteArray(), List.of(source), columns, List.of(type), "fixture", true,
                Map.of("lake.raw.source", schema.toByteArray()), Map.of(), graph);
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
