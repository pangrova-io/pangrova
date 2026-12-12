package org.pangrova.coordinator.indexing.lifecycle;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.indexing.lifecycle.gc.GcResult;
import org.pangrova.observability.api.metrics.LongCounter;
import org.pangrova.observability.noop.NoOpMetricsProvider;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class IndexLifecycleGcMetricsTest {

    @Test
    void reportsMappingRetirementSeparatelyFromPhysicalReclaim() {
        var provider = new RecordingProvider();
        var metrics = new IndexLifecycleMetrics(provider);
        var retired = new GcResult(true, 6, 0, 0, 1, 6, new GcResult.DroppedProgress(0, 1, 0, 0, 0));
        metrics.recordGcCycle(retired.orphanedCount(), retired.artifactsReclaimed(), retired.purgedCount());

        assertEquals(6L, provider.counters.get("pangrova.index.gc.retired_mappings"));
        assertFalse(provider.counters.containsKey("pangrova.index.gc.orphaned_files"));

        var reclaimed = new GcResult(true, 0, 3, 4, 1, 0, new GcResult.DroppedProgress(2, 1, 0, 0, 0));
        metrics.recordGcCycle(reclaimed.orphanedCount(), reclaimed.artifactsReclaimed(), reclaimed.purgedCount());
        assertEquals(6L, provider.counters.get("pangrova.index.gc.retired_mappings"));
        assertEquals(7L, provider.counters.get("pangrova.index.gc.orphaned_files"));
        assertEquals(2L, provider.counters.get("pangrova.index.gc.purged_indexes"));
    }

    @Test
    void recordsVisitedRowsEvenWhenNoMappingIsEligible() {
        var provider = new RecordingProvider();
        var metrics = new IndexLifecycleMetrics(provider);
        metrics.recordGcSweep(16, 16384, 3);
        assertEquals(16L, provider.counters.get("pangrova.index.gc.mapping_pages_visited"));
        assertEquals(16384L, provider.counters.get("pangrova.index.gc.mapping_rows_visited"));
        assertEquals(3L, provider.counters.get("pangrova.index.gc.dropped_pages_visited"));
        assertFalse(provider.counters.containsKey("pangrova.index.gc.retired_mappings"));
    }

    @Test
    void reportsDeferredDroppedDescriptorsSeparatelyFromFailures() {
        var provider = new RecordingProvider();
        var metrics = new IndexLifecycleMetrics(provider);
        metrics.recordDroppedRetirement(256, 3, 1);
        assertEquals(256L, provider.counters.get("pangrova.index.gc.dropped_mappings_retired"));
        assertEquals(3L, provider.counters.get("pangrova.index.gc.dropped_deferred"));
        assertEquals(1L, provider.counters.get("pangrova.index.gc.dropped_failed"));
    }

    private static final class RecordingProvider extends NoOpMetricsProvider {
        private final Map<String, Long> counters = new HashMap<>();

        @Override
        public LongCounter createCounter(String name, String description, String unit) {
            return delta -> counters.merge(name, delta, Long::sum);
        }
    }
}
