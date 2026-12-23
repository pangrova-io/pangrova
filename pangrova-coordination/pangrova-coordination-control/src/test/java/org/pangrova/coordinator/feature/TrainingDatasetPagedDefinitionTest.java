package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetPagedDefinitionTest {
    private static final String DEFINITION = """
            {"source_snapshots":{"lake.raw.source":"42"},
             "source_query":"SELECT id,label FROM lake.raw.source",
             "schema":{"id":"BIGINT","label":"VARCHAR"},
             "lineage":["lake.raw.source"],"retention_until_epoch_ms":1893456000000,"read_strategy":"SNAPSHOT",
             "external_media":{"format":"dataset-media-declarations-v2","memberCount":257,"rootSha256":"%s"}}
            """.formatted("a".repeat(64));

    @Test
    void pagedHeaderCannotBecomeOrdinaryInlineRosterOrBypassReview() {
        var validator = new TrainingDatasetDefinitionValidator();
        var definition = validator.validatePublic(DEFINITION, false);
        assertThat(TrainingDatasetDefinitionValidator.externalMedia(definition)).isEmpty();
        assertThat(TrainingDatasetDefinitionValidator.pagedExternalMedia(definition))
                .contains(new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, 257,
                        "a".repeat(64)));
        assertThat(validator.validatePublic(definition.canonicalJson(), false)).isEqualTo(definition);
        assertThatThrownBy(() -> validator.validatePublic(DEFINITION.replace("SNAPSHOT", "MATERIALIZED"), false))
                .hasMessageContaining("singleton SNAPSHOT");
        assertThatThrownBy(() -> validator.validatePublic(DEFINITION.replace("257", "0"), false)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> validator.validatePublic(DEFINITION.replace("\"external_media\":", "\"external_media_quality\":{},\"external_media\":"), false))
                .hasMessageContaining("independent admission");
    }
}
