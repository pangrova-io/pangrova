package org.pangrova.coordinator.query.audit;

// behaviour: lineage.source-revision-identity

import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.query.api.lineage.QueryLineageMetadata;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The dispatched split revision is the only authority for what a query read. */
class QueryLineageCaptureSnapshotTest {

    private static QueryLineageMetadata lineage(String... inputs) {
        return new QueryLineageMetadata(
                Arrays.stream(inputs).map(name -> new QueryLineageMetadata.Dataset(
                        "pangrova", name, List.of(), null)).toList(),
                List.of());
    }

    @Test
    void observedRevisionJoinsTheMatchingInputDataset() {
        var capture = new QueryLineageCapture();
        capture.observe("q1", "cat.schema.orders", "iceberg", "42");

        var enriched = capture.withObservedSnapshots("q1", lineage("cat.schema.orders", "cat.schema.other"));

        assertThat(enriched.inputs()).extracting(QueryLineageMetadata.Dataset::sourceSnapshot)
                .containsExactly(new SourceSnapshot("iceberg", "42"), null);
    }

    @Test
    void anUnobservedQueryKeepsItsCapturedLineage() {
        var capture = new QueryLineageCapture();
        var metadata = lineage("cat.schema.orders");

        assertThat(capture.withObservedSnapshots("q2", metadata)).isSameAs(metadata);
    }

    @Test
    void aSplitWithoutARevisionIsNotObserved() {
        var capture = new QueryLineageCapture();
        capture.observe("q3", "cat.schema.orders", "iceberg", "");
        capture.observe("q3", "", "iceberg", "42");

        assertThat(capture.withObservedSnapshots("q3", lineage("cat.schema.orders")).inputs().get(0).sourceSnapshot())
                .isNull();
    }

    @Test
    void twoRevisionsForOneSourceAreRejected() {
        var capture = new QueryLineageCapture();
        capture.observe("q4", "cat.schema.orders", "iceberg", "42");

        assertThatThrownBy(() -> capture.observe("q4", "cat.schema.orders", "iceberg", "43"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("two source revisions");
    }

    @Test
    void repeatingTheSameRevisionIsIdempotent() {
        var capture = new QueryLineageCapture();
        capture.observe("q5", "cat.schema.orders", "iceberg", "42");
        capture.observe("q5", "cat.schema.orders", "iceberg", "42");

        assertThat(capture.withObservedSnapshots("q5", lineage("cat.schema.orders")).inputs().get(0).sourceSnapshot())
                .isEqualTo(new SourceSnapshot("iceberg", "42"));
    }

    @Test
    void releasingTheQueryDropsItsObservedRevisions() {
        var capture = new QueryLineageCapture();
        capture.observe("q6", "cat.schema.orders", "iceberg", "42");
        capture.releaseLineage("q6");
        var metadata = lineage("cat.schema.orders");

        assertThat(capture.withObservedSnapshots("q6", metadata)).isSameAs(metadata);
        assertThat(capture.trackedQueries()).isZero();
    }

    @Test
    void observationsAreNeverShedWhenTheRegistryGrows() {
        var capture = new QueryLineageCapture();
        for (int query = 0; query <= QueryLineageCapture.MAX_TRACKED_QUERIES; query++) {
            capture.observe("bulk" + query, "cat.schema.orders", "iceberg", "1");
        }
        var lastQuery = "bulk" + QueryLineageCapture.MAX_TRACKED_QUERIES;

        assertThat(capture.withObservedSnapshots(lastQuery, lineage("cat.schema.orders"))
                .inputs().get(0).sourceSnapshot()).isEqualTo(new SourceSnapshot("iceberg", "1"));
    }

    @Test
    void everySourceOfAQueryKeepsItsOwnRevision() {
        var capture = new QueryLineageCapture();
        capture.observe("q7", "cat.schema.orders", "iceberg", "42");
        capture.observe("q7", "cat.schema.lines", "paimon", "7");

        assertThat(capture.withObservedSnapshots("q7", lineage("cat.schema.orders", "cat.schema.lines"))
                .inputs()).extracting(QueryLineageMetadata.Dataset::sourceSnapshot)
                .containsExactly(new SourceSnapshot("iceberg", "42"), new SourceSnapshot("paimon", "7"));
    }
}
