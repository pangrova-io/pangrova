package org.pangrova.client.http;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.dataset.DatasetRangeCheckpoint;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.dataset.DatasetVersionStatus;
import org.pangrova.common.client.dataset.DatasetVersionStatus.SourceVersion;
import org.pangrova.common.enums.DatasetReadCapability;
import org.pangrova.common.enums.DatasetReadStrategy;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.json.JsonMapperFactory;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetRangeCheckpointCodecTest {
    @Test
    void deterministicPartitionsCoverImmutableOrderedRowsWithoutEmptyTasks() {
        var request = request();
        assertThat(request.partition(0, 3)).contains(range(request, 100, 104));
        assertThat(request.partition(1, 3)).contains(range(request, 104, 107));
        assertThat(request.partition(2, 3)).contains(range(request, 107, 110));
        var narrow = range(request, 100, 102);
        assertThat(narrow.partition(0, 4)).contains(range(request, 100, 101));
        assertThat(narrow.partition(1, 4)).contains(range(request, 101, 102));
        assertThat(narrow.partition(2, 4)).isEmpty();
        assertThat(narrow.partition(3, 4)).isEmpty();
    }

    @Test
    void confirmedCheckpointRoundTripsPythonVersionTwoAndResumesExactProjection() throws Exception {
        var request = request();
        var original = DatasetRangeCheckpoint.begin(request);
        var confirmed = original.advance(100, 104);
        assertThat(original.nextPosition()).isEqualTo(100);
        assertThat(confirmed.remainingRequest(request)).contains(range(request, 104, 110));
        var json = DatasetRangeCheckpointCodec.encode(confirmed);
        var pythonDocument = JsonMapperFactory.reader().readTree("""
                {
                  "checkpoint_version": 2,
                  "manifest": {
                    "catalog": "lake", "schema": "training", "name": "samples", "version": 7,
                    "manifest_sha256": "%s", "schema_sha256": "%s",
                    "order_version": "artifact-manifest-order-v1",
                    "columns": ["id", "payload"], "row_count": 110,
                    "retention_until_epoch_ms": 2000000000000,
                    "source_versions": [
                      {"source_id":"lake.raw.images","format":"LANCE","snapshot":"8"},
                      {"source_id":"lake.raw.samples","format":"ICEBERG","snapshot":"42"}
                    ]
                  },
                  "range": {"start":100,"stop":110,"columns":["payload","id"]},
                  "next_position":104
                }
                """.formatted("a".repeat(64), "b".repeat(64)));
        assertThat(JsonMapperFactory.reader().readTree(json)).isEqualTo(pythonDocument);
        assertThat(DatasetRangeCheckpointCodec.decode(json, request)).isEqualTo(confirmed);
        assertThat(confirmed.advance(104, 110).complete()).isTrue();
        assertThat(confirmed.advance(104, 110).remainingRequest()).isEmpty();
    }

    @Test
    void rejectsAmbiguousPositionsAndChangedProjectionBeforeResuming() {
        var request = request();
        var json = DatasetRangeCheckpointCodec.encode(DatasetRangeCheckpoint.begin(request).advance(100, 104));
        String duplicate = "{\"next_position\":101," + json.substring(1);
        assertThatThrownBy(() -> DatasetRangeCheckpointCodec.decode(duplicate, request))
                .isInstanceOf(IllegalArgumentException.class);
        var reversed = new DatasetRangeRequest(request.versionStatus(), 100, 110, List.of("id", "payload"));
        assertThatThrownBy(() -> DatasetRangeCheckpointCodec.decode(json, reversed))
                .isInstanceOf(IllegalArgumentException.class);
    }

    static DatasetRangeRequest request() {
        var version = new DatasetVersionStatus(new DatasetVersionId("lake", "training", "samples", 7),
                DatasetVersionState.PUBLISHED, DatasetReadStrategy.MATERIALIZED, DatasetReadCapability.MATERIALIZED_RANGE,
                "a".repeat(64), "b".repeat(64), List.of("id", "payload"), 110L,
                DatasetVersionStatus.MATERIALIZED_ORDER_VERSION, 0, 2_000_000_000_000L,
                "generation", "job", List.of(new SourceVersion("lake.raw.images", "LANCE", "8"),
                        new SourceVersion("lake.raw.samples", "ICEBERG", "42")));
        return new DatasetRangeRequest(version, 100, 110, List.of("payload", "id"));
    }

    private static DatasetRangeRequest range(DatasetRangeRequest original, long start, long stop) {
        return new DatasetRangeRequest(original.versionStatus(), start, stop, original.columns());
    }
}
