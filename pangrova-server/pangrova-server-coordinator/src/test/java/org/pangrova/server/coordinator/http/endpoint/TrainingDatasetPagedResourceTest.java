package org.pangrova.server.coordinator.http.endpoint;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.common.json.CanonicalJsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetPagedResourceTest {
    @Test
    void parsesOnlyOneCanonicalBodyAndExactBoundedSiblingPath() {
        var json = CanonicalJsonMapper.readValueUnchecked("""
                {
                  "declaration": {
                    "members": [
                      {
                        "memberId": "clip-a",
                        "stageId": "58970be2-1392-412c-86a1-3d6d3d961a24",
                        "stageRevision": "2031-01-01T00:00:00Z",
                        "profileName": "media",
                        "profileIncarnation": "9b4efa82-b028-4acc-872a-2f7a4ad35e8c",
                        "profileRevision": 7,
                        "path": "media.bin",
                        "object": {
                          "provider": "S3",
                          "scopeSha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                          "objectKey": "stage/media.bin",
                          "versionId": "old",
                          "sizeBytes": 100
                        },
                        "objectSha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "offset": 11,
                        "length": 31
                      }
                    ]
                  },
                  "siblings": []
                }
                """, JsonNode.class);
        var page = TrainingDatasetsResource.parseMediaDeclaration(0, json);
        assertThat(page.require(new DatasetMediaPageDeclaration.Header(
                DatasetMediaPageDeclaration.FORMAT, 1,
                "2cb318e15fe1fdeae79ad162506bf810d9b83cf7c9c2690cb18d905f5f223ffa")))
                .isEqualTo("2cb318e15fe1fdeae79ad162506bf810d9b83cf7c9c2690cb18d905f5f223ffa");
        assertThatThrownBy(() -> TrainingDatasetsResource.parseMediaDeclaration(-1, json))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingDatasetsResource.parseMediaDeclaration(0,
                CanonicalJsonMapper.readValueUnchecked("{\"declaration\":{},\"siblings\":[]}", JsonNode.class)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
