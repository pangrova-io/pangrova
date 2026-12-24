package org.pangrova.coordinator.feature;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.common.json.CanonicalJsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetPagedDerivedDefinitionValidatorTest {
    private static final int PAGED_MEMBERS = 257;
    private final TrainingDatasetDefinitionValidator validator = new TrainingDatasetDefinitionValidator();

    @Test
    void publicCreateAndRetainedReplayBindTheSamePagedOutputCommitment() throws Exception {
        var node = definition();
        var accepted = validator.validatePublic(node.toString(), false);
        validator.requireNewDerivedOutput(accepted);
        assertThat(TrainingDatasetDefinitionValidator.pagedExternalMedia(accepted).orElseThrow().memberCount())
                .isEqualTo(PAGED_MEMBERS);
        assertThat(TrainingDatasetDefinitionValidator.externalMediaDerivation(accepted).orElseThrow()
                .outputDeclaration()).isEqualTo(TrainingDatasetDefinitionValidator.pagedExternalMedia(accepted)
                .orElseThrow());
        assertThat(validator.validatePublic(accepted.canonicalJson(), false)).isEqualTo(accepted);
        var recipe = (ObjectNode) node.required("external_media_derivation");
        var declared = (ObjectNode) recipe.required("outputDeclaration");
        declared.put("rootSha256", "e".repeat(64));
        assertThatThrownBy(() -> validator.validatePublic(node.toString(), false)).hasMessageContaining("commitment");
        declared.put("rootSha256", "a".repeat(64));
        recipe.putObject("outputMembers").put("one", "b".repeat(64));
        assertThatThrownBy(() -> validator.validatePublic(node.toString(), false)).hasMessageContaining("commitment");
        recipe.remove("outputMembers");
        recipe.putObject("nativeGeneratedValue").put("artifactId", "not-authoritative");
        assertThatThrownBy(() -> validator.validatePublic(node.toString(), false)).hasMessageContaining("commitment");
    }

    private static ObjectNode definition() throws Exception {
        var node = (ObjectNode) CanonicalJsonMapper.readTree("""
                {"source_snapshots":{"lake.raw.source":"42"},
                 "source_query":"SELECT id,label FROM lake.raw.source",
                 "schema":{"id":"BIGINT","label":"VARCHAR"},
                 "lineage":["lake.raw.source"],"retention_until_epoch_ms":1893456000000,"read_strategy":"SNAPSHOT"}
                """);
        var header = node.putObject("external_media").put("format", DatasetMediaPageDeclaration.FORMAT)
                .put("memberCount", PAGED_MEMBERS).put("rootSha256", "a".repeat(64));
        var recipe = node.putObject("external_media_derivation");
        recipe.putObject("original").put("catalog", "lake").put("schema", "training")
                .put("dataset", "source").put("version", 1)
                .put("manifestSha256", "b".repeat(64)).put("mediaRootSha256", "c".repeat(64));
        recipe.putNull("supersedes").put("programVersion", "redaction-v3").put("programSha256", "d".repeat(64))
                .put("parametersSha256", "f".repeat(64)).putNull("modelSha256")
                .put("outputSchemaSha256", "e".repeat(64)).set("outputDeclaration", header.deepCopy());
        return node;
    }
}
