package org.pangrova.governance.lineage.openlineage;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.openlineage.client.transports.HttpConfig;
import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.governance.api.lineage.DatasetRef;
import org.pangrova.governance.api.lineage.ExternalMediaInputReadReceipt;
import org.pangrova.governance.api.lineage.LineageEvent;
import org.pangrova.governance.api.lineage.SourceSnapshot;

import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

class ExternalMediaOpenLineageHttpTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void exactMediaEvidenceIsAnInputFacetAndNeverAChangingDatasetVersion() throws Exception {
        String stableManifest = "a".repeat(64);
        String changedManifest = "b".repeat(64);
        String mediaRoot = "c".repeat(64);
        String forward = "d".repeat(64);
        String reversed = "e".repeat(64);
        List<JsonNode> captured = new CopyOnWriteArrayList<>();
        var listener = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        listener.createContext("/api/v1/lineage", exchange -> {
            try (exchange) {
                assertThat(exchange.getRequestMethod()).isEqualTo("POST");
                captured.add(MAPPER.readTree(exchange.getRequestBody()));
                exchange.sendResponseHeaders(200, -1);
            }
        });
        listener.start();
        var config = new HttpConfig();
        config.setUrl(URI.create("http://127.0.0.1:" + listener.getAddress().getPort()));
        config.setTimeoutInMillis(5_000);
        try (OpenLineageHttpTransport sut = new OpenLineageHttpTransport(config, "pangrova")) {
            sut.send(mediaEvent("media-forward", stableManifest, mediaRoot, forward));
            sut.send(mediaEvent("media-reversed", stableManifest, mediaRoot, reversed));
            sut.send(mediaEvent("media-relabelled", stableManifest, mediaRoot, forward));
            sut.send(mediaEvent("media-new-release", changedManifest, mediaRoot, forward));
        } finally {
            listener.stop(0);
        }
        assertThat(captured).hasSize(4);
        var f = captured.get(0).at("/inputs/0");
        var r = captured.get(1).at("/inputs/0");
        var relabelled = captured.get(2).at("/inputs/0");
        var newRelease = captured.get(3).at("/inputs/0");
        assertThat(f.at("/facets/version/datasetVersion").asText()).isEqualTo(stableManifest);
        assertThat(r.at("/facets/version/datasetVersion").asText()).isEqualTo(stableManifest);
        assertThat(newRelease.at("/facets/version/datasetVersion").asText()).isEqualTo(changedManifest);
        assertThat(f.at("/inputFacets/pangrova_external_media/mediaRootSha256").asText()).isEqualTo(mediaRoot);
        assertThat(f.at("/inputFacets/pangrova_external_media/orderedSlicesSha256").asText()).isEqualTo(forward);
        assertThat(r.at("/inputFacets/pangrova_external_media/orderedSlicesSha256").asText()).isEqualTo(reversed);
        assertThat(relabelled.at("/inputFacets/pangrova_external_media")).isEqualTo(
                f.at("/inputFacets/pangrova_external_media"));
        assertThat(f.at("/inputFacets/pangrova_external_media").size()).isEqualTo(4);
        assertThat(f.at("/inputFacets/pangrova_external_media/_schemaURL").asText())
                .endsWith("/schemas/lineage/external-media-read-v1.json");
        assertThat(f.at("/facets/pangrova_external_media").isMissingNode()).isTrue();
        assertThat(f.toString()).doesNotContain("objectKey", "offset", "requestId", "memberId", "storageProfile");
    }

    private static LineageEvent mediaEvent(String id, String manifest, String mediaRoot, String orderedSlices) {
        return new LineageEvent(LineageEventType.COMPLETE, id, "pangrova-query", null,
                List.of(new DatasetRef("pangrova", "lake.ml.retained", List.of(), new SourceSnapshot(null, manifest),
                        new ExternalMediaInputReadReceipt(mediaRoot, orderedSlices))),
                List.of(), Map.of(), Instant.EPOCH);
    }

}
