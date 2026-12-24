package org.pangrova.indexing.pruning;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.SpatialOp;
import org.pangrova.connector.api.index.predicate.OrPredicate;
import org.pangrova.connector.api.index.predicate.RangeQuery;
import org.pangrova.connector.api.index.predicate.SpatialQuery;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class IndexSpatialBoxTest {
    @Test
    void canonicalRtreeBuildAxesComposeTopLevelRangesIntoOneConservativeHint() {
        var descriptor = spatial(List.of("longitude", "latitude"));
        var longitude = new RangeQuery("longitude", 100L, null, false, false);
        var position = new RangeQuery("latitude", new BigDecimal("0.1"), 30.0, true, true);
        var maximumLongitude = new RangeQuery("longitude", null, 120L, false, true);
        var extraLower = new RangeQuery("longitude", 90L, null, false, false);
        var hints = new IndexPredicateAnalyzer().analyze(
                List.of(maximumLongitude, position, longitude, extraLower), List.of(descriptor));
        assertThat(hints).singleElement().satisfies(hint -> {
            assertThat(hint.descriptor()).isEqualTo(descriptor);
            var rect = (SpatialQuery) hint.predicate();
            assertThat(rect.column()).isEqualTo("longitude");
            assertThat(rect.op()).isEqualTo(SpatialOp.INTERSECTS);
            assertThat(rect.minX()).isEqualTo(Math.nextDown(100.0));
            assertThat(rect.maxX()).isEqualTo(Math.nextUp(120.0));
            assertThat(rect.minY()).isEqualTo(Math.nextDown(0.1));
            assertThat(rect.maxY()).isEqualTo(Math.nextUp(30.0));
        });
    }

    @Test
    void cannotSkipWithOneAxisOrUnboundedAmbiguousAndNonFiniteCoordinates() {
        var descriptor = spatial(List.of("x", "y"));
        var x = new RangeQuery("x", 0.0, 1.0, true, true);
        var y = new RangeQuery("y", 0.0, 1.0, true, true);
        var analyzer = new IndexPredicateAnalyzer();
        assertThat(analyzer.analyze(List.of(x), List.of(descriptor))).isEmpty();
        assertThat(analyzer.analyze(List.of(x, new RangeQuery("y", 0.0, null, true, true)),
                List.of(descriptor))).isEmpty();
        assertThat(analyzer.analyze(List.of(x, new RangeQuery("y", 0.0, Double.NaN, true, true)),
                List.of(descriptor))).isEmpty();
        assertThat(analyzer.analyze(List.of(x, new OrPredicate("y",
                List.of(y, new RangeQuery("y", 20.0, 30.0, true, true)))), List.of(descriptor))).isEmpty();
        assertThat(analyzer.analyze(List.of(x, y), List.of(spatial(List.of("x", "y", "z"))))).isEmpty();
        assertThat(analyzer.analyze(List.of(new SpatialQuery("x", 0, 0, 1, 1, SpatialOp.INTERSECTS)),
                List.of(descriptor))).isEmpty();
    }

    private static IndexDescriptor spatial(List<String> columns) {
        return new IndexDescriptor("index-1", "idx", "lake", "raw", "items", columns, IndexType.R_TREE,
                Map.of(), IndexState.READY, null, 8, "fixed-snapshot", "fixed-snapshot",
                Instant.EPOCH, Instant.EPOCH, "tenant");
    }
}
