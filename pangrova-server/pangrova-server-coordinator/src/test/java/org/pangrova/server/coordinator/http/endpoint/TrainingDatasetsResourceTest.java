package org.pangrova.server.coordinator.http.endpoint;

import org.junit.jupiter.api.Test;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.feature.TrainingDatasetReadService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetsResourceTest {
    private static final String BODY = """
            {"catalog":"lake","schema":"training","name":"samples","version":1,
             "manifestSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
             "split":"all","epoch":0,"orderVersion":"artifact-manifest-order-v1",
             "start":0,"stop":3,"columns":["label","id"]}
            """;

    @Test
    void pageMetadataContainsOnlyExactGlobalRangeEchoAndBoundedCounters() throws Exception {
        var mapper = JsonMapperFactory.create();
        var body = mapper.readTree(BODY);
        var range = TrainingDatasetsResource.parseRange(body);
        var response = mapper.readTree(mapper.writeValueAsBytes(
                new TrainingDatasetReadService.NextPage(range, 2, 4096, 1)));
        assertThat(response.size()).isEqualTo(4);
        assertThat(response.get("range")).isEqualTo(body);
        assertThat(response.get("pageStop").longValue()).isEqualTo(2);
        assertThat(response.get("fullObjectBytes").longValue()).isEqualTo(4096);
        assertThat(response.get("objectCount").intValue()).isEqualTo(1);
        assertThatThrownBy(() -> new TrainingDatasetReadService.NextPage(range, 0, 4096, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TrainingDatasetReadService.NextPage(range, 4, 4096, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TrainingDatasetReadService.NextPage(range, 2, 0, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TrainingDatasetReadService.NextPage(range, 2, 4096, 257))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void versionMetadataOwnsImmutableColumnAndSplitSnapshots() {
        var columns = new java.util.ArrayList<>(java.util.List.of("id"));
        var counts = new java.util.HashMap<>(java.util.Map.of("all", 3L));
        var metadata = new TrainingDatasetsResource.VersionMetadata("lake", "training", "samples", 1,
                "PUBLISHED", "generation", "manifest", "schema", columns, counts,
                "artifact-manifest-order-v1", 0, 1000, "job");
        columns.clear();
        counts.clear();
        assertThat(metadata.columns()).containsExactly("id");
        assertThat(metadata.splitRowCounts()).containsEntry("all", 3L);
        assertThatThrownBy(() -> metadata.columns().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> metadata.splitRowCounts().clear()).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void requiresExactTypedRangeRequestAndPreservesProjectionOrder() throws Exception {
        var body = (com.fasterxml.jackson.databind.node.ObjectNode) JsonMapperFactory.create().readTree(BODY);
        var range = TrainingDatasetsResource.parseRange(body);
        assertThat(range.version()).isEqualTo(1);
        assertThat(range.columns()).containsExactly("label", "id");
        assertThat(range.start()).isZero();
        assertThat(range.stop()).isEqualTo(3);
        var missing = body.deepCopy();
        missing.remove("epoch");
        assertThatThrownBy(() -> TrainingDatasetsResource.parseRange(missing))
                .isInstanceOf(IllegalArgumentException.class);
        var coercion = body.deepCopy().put("start", "0");
        assertThatThrownBy(() -> TrainingDatasetsResource.parseRange(coercion))
                .isInstanceOf(IllegalArgumentException.class);
        var unknown = body.deepCopy().put("storageAuthority", "not-a-client-field");
        assertThatThrownBy(() -> TrainingDatasetsResource.parseRange(unknown))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
