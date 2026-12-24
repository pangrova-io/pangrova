package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetExternalMediaDerivationTest {
    private static final Instant HORIZON = Instant.parse("2035-01-01T00:00:00Z");
    private static final String SCHEMA = "c".repeat(64);

    @Test
    void approvedInputAndImmutableWorkerProofJoinTheExactRecipe() throws Exception {
        var declaration = declaration();
        var recipe = DatasetExternalMediaDerivation.read(recipe(), declaration);
        assertThat(recipe.requireOriginalInput(
                new Key(new TrainingDatasetId("current-tenant", "lake", "training", "derived"), 4)))
                .isEqualTo(new Key(new TrainingDatasetId("current-tenant", "lake", "training", "original"), 3));
        var proof = new DatasetExternalMediaManifest("a".repeat(64), HORIZON,
                declaration.members().stream().map(member -> member.prove(
                        member.object(), member.objectSha256(), HORIZON)).toList());
        recipe.requireOutput(SCHEMA, proof);
        assertThatThrownBy(() -> recipe.requireOutput("e".repeat(64), proof)).hasMessageContaining("sealed recipe");
        assertThatThrownBy(() -> recipe.requireOriginalInput(
                new Key(new TrainingDatasetId("another-tenant", "lake", "training", "original"), 3)))
                .hasMessageContaining("different already published Dataset version");
    }

    @Test
    void unchangedWholeObjectDigestCannotQualifyADifferentSelectedOutput() throws Exception {
        var declaration = declaration();
        var member = declaration.members().get(0);
        // The exact whole object and version remain the same; only its visible
        // byte extent changes. That cannot represent a full derivation output.
        var recipe = DatasetExternalMediaDerivation.read(recipe(), declaration);
        recipe.requireCompleteDeclaration(declaration);
        for (long offset : List.of(0L, 1L)) {
            for (long length : List.of(0L, 11L)) {
                var clipped = new DatasetExternalMediaManifest.DeclaredMember(member.memberId(), member.stageId(),
                        member.stageRevision(), member.profileName(), member.profileIncarnation(), member.profileRevision(),
                        member.path(), member.object(), member.objectSha256(), offset, length);
                var changed = new DatasetExternalMediaManifest.Declaration(List.of(clipped));
                // Recovery of an original historical definition never rewrites its canonical recipe.
                assertThat(DatasetExternalMediaDerivation.read(recipe(), changed)).isEqualTo(recipe);
                assertThatThrownBy(() -> recipe.requireCompleteDeclaration(changed)).hasMessageContaining("complete");
                var proof = new DatasetExternalMediaManifest("a".repeat(64), HORIZON,
                        List.of(clipped.prove(clipped.object(), clipped.objectSha256(), HORIZON)));
                assertThatThrownBy(() -> recipe.requireOutput(SCHEMA, proof)).hasMessageContaining("complete");
            }
        }
    }

    @Test
    void renamedMembersAndMutableInputCoordinatesCannotBeAdmitted() throws Exception {
        var original = recipe();
        var changed = original.deepCopy();
        ((com.fasterxml.jackson.databind.node.ObjectNode) changed.path("outputMembers")).put("labels", "f".repeat(64));
        assertThatThrownBy(() -> DatasetExternalMediaDerivation.read(changed, declaration()))
                .hasMessageContaining("digest roster");
        var changedSource = original.deepCopy();
        ((com.fasterxml.jackson.databind.node.ObjectNode) changedSource.path("original")).put("version", 0);
        assertThatThrownBy(() -> DatasetExternalMediaDerivation.read(changedSource, declaration()))
                .hasMessageContaining("derived-media recipe");
    }

    @Test
    void onlyAnEarlierVersionOfTheSameLogicalDatasetCanBeSuperseded() throws Exception {
        var body = recipe();
        var older = body.putObject("supersedes").put("catalog", "lake").put("schema", "training")
                .put("dataset", "labels").put("version", 2)
                .put("manifestSha256", "a".repeat(64)).put("mediaRootSha256", "b".repeat(64));
        var target = new Key(new TrainingDatasetId("tenant", "lake", "training", "labels"), 3);
        assertThat(DatasetExternalMediaDerivation.read(body, declaration()).requirePredecessor(target))
                .contains(new Key(target.id(), 2));
        older.put("version", 3);
        assertThatThrownBy(() -> DatasetExternalMediaDerivation.read(body, declaration()).requirePredecessor(target))
                .hasMessageContaining("earlier version");
        older.put("version", 2).put("dataset", "different");
        assertThatThrownBy(() -> DatasetExternalMediaDerivation.read(body, declaration()).requirePredecessor(target))
                .hasMessageContaining("same logical Dataset");
    }

    @Test
    void historicalRecipesKeepTheirExactCanonicalShapeAndNewApprovalsAreCanonicalAndDistinct() throws Exception {
        var old = recipe();
        var original = DatasetExternalMediaDerivation.read(old, declaration());
        var canonical = CanonicalJsonMapper.writeValueAsString(original);
        assertThat(CanonicalJsonMapper.readTree(canonical)).isEqualTo(old);
        var modified = old.deepCopy();
        var selected = modified.putArray("annotationApprovals");
        selected.addObject().put("annotationId", "32d63946-b272-4893-b10b-51e99de0f014")
                .put("eventId", "e1576ea3-79cb-43b7-8eee-16bb6f3c69bd").put("annotationSha256", "a".repeat(64));
        var approved = DatasetExternalMediaDerivation.read(modified, declaration());
        assertThat(approved.annotationApprovals()).hasSize(1);
        assertThat(CanonicalJsonMapper.readTree(CanonicalJsonMapper.writeValueAsString(approved))).isEqualTo(modified);
        selected.add(selected.get(0).deepCopy());
        assertThatThrownBy(() -> DatasetExternalMediaDerivation.read(modified, declaration()))
                .hasMessageContaining("derived-media recipe");
        selected.removeAll();
        assertThatThrownBy(() -> DatasetExternalMediaDerivation.read(modified, declaration()))
                .hasMessageContaining("derived-media recipe");
    }

    @Test
    void nativeReceiptExtendsOnlyNewRecipesWithoutChangingHistoricalCanonicalIdentity() throws Exception {
        var old = recipe();
        var historical = DatasetExternalMediaDerivation.read(old, declaration());
        assertThat(historical.nativeGeneratedValue()).isNull();
        assertThat(CanonicalJsonMapper.readTree(CanonicalJsonMapper.writeValueAsString(historical))).isEqualTo(old);
        var extended = old.deepCopy().put("modelSha256", "1".repeat(64));
        var nativeReceipt = extended.putObject("nativeGeneratedValue").put("artifactId", "generation-artifact")
                .put("generation", "2".repeat(64)).put("sourceId", "lake.training.generated")
                .put("sourceSnapshot", "42").put("manifestSha256", "3".repeat(64))
                .put("targetColumn", "embedding").put("modelSignatureSha256", "4".repeat(64));
        var current = DatasetExternalMediaDerivation.read(extended, declaration());
        assertThat(current.nativeGeneratedValue().targetColumn()).isEqualTo("embedding");
        assertThat(CanonicalJsonMapper.readTree(CanonicalJsonMapper.writeValueAsString(current))).isEqualTo(extended);
        nativeReceipt.put("generation", "not-digest");
        assertThatThrownBy(() -> DatasetExternalMediaDerivation.read(extended, declaration()))
                .hasMessageContaining("recipe");
        nativeReceipt.put("generation", "2".repeat(64));
        extended.putNull("modelSha256");
        assertThatThrownBy(() -> DatasetExternalMediaDerivation.read(extended, declaration()))
                .hasMessageContaining("recipe");
        extended.putNull("nativeGeneratedValue");
        assertThatThrownBy(() -> DatasetExternalMediaDerivation.read(extended, declaration()))
                .hasMessageContaining("recipe");
    }

    @Test
    void pagedOutputBindsExactOriginalDeclarationWithoutASecondRosterOrNativeClaim() throws Exception {
        var header = new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, 257,
                "a".repeat(64));
        var node = recipe();
        node.remove("outputMembers");
        node.set("outputDeclaration", CanonicalJsonMapper.readTree(CanonicalJsonMapper.writeValueAsString(header)));
        var paged = DatasetExternalMediaDerivation.readPaged(node, header);
        assertThat(paged.pagedOutput()).isTrue();
        assertThat(paged.outputMembers()).isNull();
        assertThat(paged.outputDeclaration()).isEqualTo(header);
        assertThat(CanonicalJsonMapper.readTree(CanonicalJsonMapper.writeValueAsString(paged))).isEqualTo(node);
        paged.requirePagedOutputSchema(SCHEMA);
        assertThatThrownBy(() -> paged.requirePagedOutputSchema("b".repeat(64))).hasMessageContaining("schema");
        assertThatThrownBy(() -> DatasetExternalMediaDerivation.readPaged(node,
                new DatasetMediaPageDeclaration.Header(header.format(), 258, header.rootSha256())))
                .hasMessageContaining("commitment");
        assertThatThrownBy(() -> DatasetExternalMediaDerivation.read(node, declaration()))
                .hasMessageContaining("recipe");
        node.putObject("outputMembers").put("labels", "6".repeat(64));
        assertThatThrownBy(() -> DatasetExternalMediaDerivation.readPaged(node, header))
                .hasMessageContaining("commitment");
        node.remove("outputMembers");
        node.putObject("nativeGeneratedValue").put("artifactId", "not-an-original-receipt");
        assertThatThrownBy(() -> DatasetExternalMediaDerivation.readPaged(node, header))
                .hasMessageContaining("commitment");
    }

    private static com.fasterxml.jackson.databind.node.ObjectNode recipe() throws Exception {
        return (com.fasterxml.jackson.databind.node.ObjectNode) CanonicalJsonMapper.readTree("""
                {"original":{"catalog":"lake","schema":"training","dataset":"original","version":3,
                    "manifestSha256":"%s","mediaRootSha256":"%s"},
                 "supersedes":null,"programVersion":"label-redaction-v3","programSha256":"%s","parametersSha256":"%s",
                 "modelSha256":null,"outputSchemaSha256":"%s","outputMembers":{"labels":"%s"}}
                """.formatted("a".repeat(64), "b".repeat(64), "4".repeat(64), "5".repeat(64), SCHEMA, "6".repeat(64)));
    }

    private static DatasetExternalMediaManifest.Declaration declaration() {
        var object = new ExactObjectRevision(StorageType.S3, "d".repeat(64), "stage/labels.json", "v2", 12);
        var member = new DatasetExternalMediaManifest.DeclaredMember("labels", UUID.randomUUID(), Instant.EPOCH,
                "stage", UUID.randomUUID(), 1, "labels.json", object, "6".repeat(64), 0, 12);
        return new DatasetExternalMediaManifest.Declaration(List.of(member));
    }
}
