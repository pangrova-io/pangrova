package org.pangrova.server.coordinator.http.endpoint;

import org.junit.jupiter.api.Test;
import org.pangrova.common.json.CanonicalJsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetPagedQualityRequestTest {
    @Test
    void sameOriginalMediaPageRequestCarriesOnlyItsExactOptionalQualityAssignments() {
        String body = """
                {"declaration":{"members":[{"memberId":"clip-a","stageId":"58970be2-1392-412c-86a1-3d6d3d961a24",
                  "stageRevision":"2031-01-01T00:00:00Z","profileName":"media",
                  "profileIncarnation":"9b4efa82-b028-4acc-872a-2f7a4ad35e8c","profileRevision":7,"path":"media.bin",
                  "object":{"provider":"S3","scopeSha256":"%s","objectKey":"stage/media.bin","versionId":"old",
                   "sizeBytes":100},"objectSha256":"%s","offset":11,"length":31}]},
                 "siblings":[],"quality":{"assignments":[{"memberId":"clip-a","groupId":"scene","split":"TRAIN"}],
                  "siblings":[]}}
                """.formatted("b".repeat(64), "a".repeat(64));
        var json = (ObjectNode) CanonicalJsonMapper.readValueUnchecked(body, com.fasterxml.jackson.databind.JsonNode.class);
        var parsed = TrainingDatasetsResource.parseMediaDeclaration(0, json);
        assertThat(parsed.quality().assignments().get(0).memberId()).isEqualTo("clip-a");
        assertThat(parsed.quality().assignments().get(0).split()).isEqualTo("TRAIN");
        ((ObjectNode) json.get("quality")).put("passed", true);
        assertThatThrownBy(() -> TrainingDatasetsResource.parseMediaDeclaration(0, json))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
