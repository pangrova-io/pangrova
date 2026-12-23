package org.pangrova.testing.integration.catalog;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.feature.DatasetSnapshotReadAssertions;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
import org.pangrova.parser.api.ast.statement.PublishTrainingDatasetStatement;
import org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore;
import org.pangrova.query.api.session.QuerySession;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Qualifies exact reviewed replacement bytes without making a withdrawn release readable again. */
final class DatasetStageReviewedRevisionAssertions {
    private DatasetStageReviewedRevisionAssertions() {}

    record RetainedFeedbackInput(Key key, byte[] bytes, DatasetExternalMediaAnnotation.Command lastReview) {}

    record WithdrawnStageRelease(Key key, ObjectNode definition, DatasetExternalMediaManifest root) {}

    static void verify(TrainingDatasetStatementService service, JdbcTrainingDatasetLifecycleStore store,
            QuerySession caller, S3SdkWireFixture.Session storage, DatasetStageDerivationFixture.OutputStage output,
            Identifier name, RetainedFeedbackInput input, WithdrawnStageRelease withdrawn) {
        var withdrawal = input.lastReview();
        String correction = "corrected";
        var submitted = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), withdrawal.annotationId(),
                withdrawal.eventId(), DatasetExternalMediaAnnotation.Action.SUBMIT, withdrawal.target(),
                Sha256Digests.sha256Hex(correction));
        store.appendExternalMediaAnnotation(input.key(), submitted, "stage-fixture-annotator", Instant.now());
        var approved = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), submitted.annotationId(),
                submitted.eventId(), DatasetExternalMediaAnnotation.Action.APPROVE, submitted.target(),
                submitted.annotationSha256());
        assertThatThrownBy(() -> store.appendExternalMediaAnnotation(
                input.key(), approved, "stage-fixture-annotator", Instant.now()))
                .hasMessageContaining("non-independent");
        store.appendExternalMediaAnnotation(input.key(), approved, "stage-fixture-reviewer", Instant.now());

        String originalLabels = new String(input.bytes(), StandardCharsets.UTF_8);
        String revisedBytes = correction + originalLabels.substring("raw".length());
        var revised = writeCorrection(output, revisedBytes);
        var definition = replacement(withdrawn.definition(), revised, approved);
        service.create(new CreateTrainingDatasetStatement(name, 4, false, definition.toString()), caller);
        var command = new PublishTrainingDatasetStatement(name, 4);
        var current = service.publish(command, caller);
        var currentKey = current.definition().key();
        String currentManifest = current.readManifestSha256().orElseThrow();
        var currentRoot = store.externalMedia(currentKey).orElseThrow();
        assertThat(currentRoot.sha256()).isNotEqualTo(withdrawn.root().sha256());
        assertThat(DatasetSnapshotReadAssertions.externalMediaWindow(service, currentKey, caller,
                currentManifest, currentRoot.sha256(), revised.memberId(), revised.offset(),
                Math.toIntExact(revised.length()))).isEqualTo(revisedBytes.getBytes(StandardCharsets.UTF_8));
        assertThat(service.publish(command, caller)).isEqualTo(current);
        assertThat(store.externalMedia(currentKey)).contains(currentRoot);
        assertThat(store.externalMedia(withdrawn.key())).contains(withdrawn.root());

        // A genuine successor must not reactivate predecessor output simply because its audit root is retained.
        int before = storage.wire().requests().size();
        String oldManifest = withdrawn.definition().required("external_media_derivation").required("supersedes")
                .required("manifestSha256").asText();
        var old = withdrawn.root().members().get(0);
        assertThatThrownBy(() -> DatasetSnapshotReadAssertions.externalMediaWindow(service, withdrawn.key(), caller,
                oldManifest, withdrawn.root().sha256(), old.memberId(), old.offset(), 1))
                .hasMessageContaining("original retained media lineage and approvals");
        assertThat(storage.wire().requests()).hasSize(before);
        var source = submitted.target();
        assertThat(DatasetSnapshotReadAssertions.externalMediaWindow(service, input.key(), caller,
                source.manifestSha256(), source.mediaRootSha256(), source.memberId(), source.offset(),
                Math.toIntExact(source.length()))).isEqualTo(input.bytes());
    }

    private static DatasetExternalMediaManifest.DeclaredMember writeCorrection(
            DatasetStageDerivationFixture.OutputStage output, String revisedBytes) {
        try {
            return output.write("corrected", revisedBytes);
        } catch (Exception failure) {
            throw new AssertionError("Could not stage the approved revision", failure);
        }
    }

    private static ObjectNode replacement(ObjectNode prior, DatasetExternalMediaManifest.DeclaredMember revised,
            DatasetExternalMediaAnnotation.Command approved) {
        var definition = prior.deepCopy();
        definition.set("external_media", JsonMapperFactory.create().valueToTree(
                new DatasetExternalMediaManifest.Declaration(List.of(revised))));
        var recipe = (ObjectNode) definition.required("external_media_derivation");
        recipe.put("programVersion", "labels-correction-v2");
        recipe.put("parametersSha256", approved.annotationSha256());
        recipe.putObject("outputMembers").put(revised.memberId(), revised.objectSha256());
        recipe.putArray("annotationApprovals").addObject().put("annotationId", approved.annotationId().toString())
                .put("eventId", approved.eventId().toString()).put("annotationSha256", approved.annotationSha256());
        return definition;
    }
}
