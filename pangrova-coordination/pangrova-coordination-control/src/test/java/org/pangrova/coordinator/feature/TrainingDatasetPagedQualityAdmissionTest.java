package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration;
import org.pangrova.common.json.CanonicalJsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetPagedQualityAdmissionTest {
    @Test
    void immutableQualityHeaderMustMatchTheOriginalMediaCardinalityAndIsNotAnInlineDecision() {
        var source = """
                {"source_snapshots":{"lake.raw.source":"42"},"source_query":"SELECT label FROM lake.raw.source",
                 "schema":{"label":"BIGINT"},"lineage":["lake.raw.source"],
                 "retention_until_epoch_ms":1893456000000,"read_strategy":"SNAPSHOT",
                 "external_media":{"format":"dataset-media-declarations-v2","memberCount":17,"rootSha256":"%s"},
                 "external_media_quality":{"format":"dataset-media-quality-declarations-v2","revision":"original",
                   "memberCount":17,"rootSha256":"%s","allowedUses":["TRAINING"],"minimumCounts":{"TRAIN":1}}}
                """.formatted("a".repeat(64), "b".repeat(64));
        var validator = new TrainingDatasetDefinitionValidator();
        var definition = validator.validate(source);
        var quality = TrainingDatasetDefinitionValidator.pagedMediaQuality(definition).orElseThrow();
        assertThat(quality.format()).isEqualTo(DatasetPagedMediaQualityDeclaration.FORMAT);
        assertThat(quality.memberCount()).isEqualTo(17);
        assertThat(TrainingDatasetDefinitionValidator.externalMediaQuality(definition)).isEmpty();
        var changed = (ObjectNode) CanonicalJsonMapper.readValueUnchecked(source, com.fasterxml.jackson.databind.JsonNode.class);
        ((ObjectNode) changed.get("external_media_quality")).put("memberCount", 16);
        assertThatThrownBy(() -> validator.validate(changed.toString())).hasMessageContaining("cardinality");
        ((ObjectNode) changed.get("external_media_quality")).put("memberCount", 17).put("reportPassed", true);
        assertThatThrownBy(() -> validator.validate(changed.toString())).isInstanceOf(RuntimeException.class);
    }
}
