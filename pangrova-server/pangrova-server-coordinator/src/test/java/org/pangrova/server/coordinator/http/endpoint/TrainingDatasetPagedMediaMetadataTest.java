package org.pangrova.server.coordinator.http.endpoint;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetMediaPagedProof;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.coordinator.feature.TrainingDatasetReadService.ExternalMediaMetadata;
import org.pangrova.coordinator.feature.TrainingDatasetReadService.ExternalMediaMember;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class TrainingDatasetPagedMediaMetadataTest {
    @Test
    void v2MetadataNamesItsExactCardinalityWithoutChangingLegacyWire() {
        var member = new ExternalMediaMember("clip", 0, 1, "b".repeat(64));
        var legacy = new ExternalMediaMetadata("a".repeat(64), "b".repeat(64), 0, null, List.of(member));
        assertThat(CanonicalJsonMapper.writeValueAsStringUnchecked(legacy))
                .doesNotContain("proofFormat", "memberCount");
        var paged = new ExternalMediaMetadata("a".repeat(64), "b".repeat(64), 32, null, List.of(member),
                DatasetMediaPagedProof.FORMAT, 257);
        var json = CanonicalJsonMapper.readValueUnchecked(CanonicalJsonMapper.writeValueAsStringUnchecked(paged),
                com.fasterxml.jackson.databind.JsonNode.class);
        assertThat(json.path("proofFormat").textValue()).isEqualTo(DatasetMediaPagedProof.FORMAT);
        assertThat(json.path("memberCount").intValue()).isEqualTo(257);
    }
}
