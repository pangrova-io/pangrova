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
        var retired = new GcResult(true, 6, 0, 0, 0, 1);
        metrics.recordGcCycle(retired.orphanedCount(), retired.artifactsReclaimed(), retired.purgedCount());

        assertEquals(6L, provider.counters.get("pangrova.index.gc.retired_mappings"));
        assertFalse(provider.counters.containsKey("pangrova.index.gc.orphaned_files"));

        var reclaimed = new GcResult(true, 0, 2, 3, 4, 1);
        metrics.recordGcCycle(reclaimed.orphanedCount(), reclaimed.artifactsReclaimed(), reclaimed.purgedCount());
        assertEquals(6L, provider.counters.get("pangrova.index.gc.retired_mappings"));
        assertEquals(7L, provider.counters.get("pangrova.index.gc.orphaned_files"));
        assertEquals(2L, provider.counters.get("pangrova.index.gc.purged_indexes"));
    }

    private static final class RecordingProvider extends NoOpMetricsProvider {
        private final Map<String, Long> counters = new HashMap<>();

        @Override
        public LongCounter createCounter(String name, String description, String unit) {
            return delta -> counters.merge(name, delta, Long::sum);
        }
    }
}
