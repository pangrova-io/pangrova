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
