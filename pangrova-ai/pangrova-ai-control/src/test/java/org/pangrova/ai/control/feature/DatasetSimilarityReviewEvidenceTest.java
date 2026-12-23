package org.pangrova.ai.control.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.common.json.CanonicalJsonMapper;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetSimilarityReviewEvidenceTest {
    @Test
    void wireDigestsMustBeCanonicalAndConsumableByTheExactQualityClient() throws Exception {
        var wire = (com.fasterxml.jackson.databind.node.ObjectNode) CanonicalJsonMapper.readTree("""
                {"modelSha256":"%s","reportSha256":"%s","indexGeneration":"review-1",
                 "metric":"HAMMING_64","threshold":4,"modalities":["IMAGE"]}
                """.formatted("a".repeat(64), "b".repeat(64)));
        var canonical = DatasetSimilarityReviewEvidence.read(wire);
        assertThat(canonical.modelSha256()).isEqualTo("a".repeat(64));
        canonical.requireCanonicalDigests();
        wire.put("modelSha256", "A".repeat(64));
        var historicalModel = DatasetSimilarityReviewEvidence.read(wire);
        assertThat(historicalModel.modelSha256()).isEqualTo("A".repeat(64));
        assertThatThrownBy(historicalModel::requireCanonicalDigests).isInstanceOf(IllegalArgumentException.class);
        wire.put("modelSha256", "a".repeat(64)).put("reportSha256", "B".repeat(64));
        var historicalReport = DatasetSimilarityReviewEvidence.read(wire);
        assertThat(historicalReport.reportSha256()).isEqualTo("B".repeat(64));
        assertThatThrownBy(historicalReport::requireCanonicalDigests).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DatasetSimilarityReviewEvidence("A".repeat(64), "b".repeat(64),
                "review-1", "HAMMING_64", 4, List.of("IMAGE")).requireCanonicalDigests())
                .isInstanceOf(IllegalArgumentException.class);
    }
}
