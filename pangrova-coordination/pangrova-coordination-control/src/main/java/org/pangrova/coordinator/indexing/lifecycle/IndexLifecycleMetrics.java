package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.observability.api.metrics.DoubleHistogram;
import org.pangrova.observability.api.metrics.LongCounter;
import org.pangrova.observability.api.metrics.MetricsProvider;

import java.util.List;

/**
 * Metrics collector for index lifecycle operations: GC, commit handling,
 * and consistency checking.
 *
 * <p>Registered once at coordinator startup. Each lifecycle component
 * calls the appropriate recording methods after completing operations.</p>
 */
public final class IndexLifecycleMetrics {

    // GC metrics
    private final LongCounter gcOrphanedFiles;
    private final LongCounter gcRetiredMappings;
    private final LongCounter gcMappingPagesVisited;
    private final LongCounter gcMappingRowsVisited;
    private final LongCounter gcDroppedPagesVisited;
    private final LongCounter gcDroppedMappingsRetired;
    private final LongCounter gcDroppedDeferred;
    private final LongCounter gcDroppedFailed;
    private final LongCounter gcPurgedIndexes;

    // Commit handler metrics
    private final LongCounter commitEventsReceived;
    private final LongCounter commitEventsDropped;
    private final LongCounter commitBuildsTriggered;
    private final LongCounter commitBuildsDeferred;
    private final LongCounter commitProcessingFailures;
    private final DoubleHistogram commitLatency;

    // Consistency metrics
    private final LongCounter consistencyRebuildTriggered;
    private final LongCounter consistencyLowCoverageDetected;
    private final DoubleHistogram consistencyCoverageRatio;

    // Compaction metrics (R11.5)
    private final LongCounter compactionStaleEntries;

    public IndexLifecycleMetrics(MetricsProvider metricsProvider) {
        // GC
        this.gcOrphanedFiles = metricsProvider.createCounter(
                "pangrova.index.gc.orphaned_files",
                "Index artifact reclaim operations completed by GC", "files");
        this.gcRetiredMappings = metricsProvider.createCounter(
                "pangrova.index.gc.retired_mappings",
                "Obsolete index mappings retired before physical reclamation", "mappings");
        this.gcMappingPagesVisited = metricsProvider.createCounter(
                "pangrova.index.gc.mapping_pages_visited",
                "Bounded stale mapping pages visited by GC", "pages");
        this.gcMappingRowsVisited = metricsProvider.createCounter(
                "pangrova.index.gc.mapping_rows_visited",
                "Mapping rows visited including ineligible rows", "rows");
        this.gcDroppedPagesVisited = metricsProvider.createCounter(
                "pangrova.index.gc.dropped_pages_visited",
                "Bounded dropped descriptor pages visited by GC", "pages");
        this.gcDroppedMappingsRetired = metricsProvider.createCounter(
                "pangrova.index.gc.dropped_mappings_retired",
                "Dropped descriptor mappings durably retired before physical reclaim", "mappings");
        this.gcDroppedDeferred = metricsProvider.createCounter(
                "pangrova.index.gc.dropped_deferred",
                "Dropped descriptor attempts awaiting remaining lifecycle work", "attempts");
        this.gcDroppedFailed = metricsProvider.createCounter(
                "pangrova.index.gc.dropped_failed",
                "Dropped descriptor attempts reporting an execution failure", "attempts");
        this.gcPurgedIndexes = metricsProvider.createCounter(
                "pangrova.index.gc.purged_indexes",
                "DROPPED indexes fully purged by GC", "indexes");

        // Commit handler
        this.commitEventsReceived = metricsProvider.createCounter(
                "pangrova.index.commit.events_received",
                "Commit events received from connectors", "events");
        this.commitEventsDropped = metricsProvider.createCounter(
                "pangrova.index.commit.events_dropped",
                "Commit events dropped due to full queue", "events");
        this.commitBuildsTriggered = metricsProvider.createCounter(
                "pangrova.index.commit.builds_triggered",
                "Incremental builds triggered by commit events", "builds");
        this.commitBuildsDeferred = metricsProvider.createCounter(
                "pangrova.index.commit.builds_deferred",
                "Incremental builds deferred due to pool saturation", "builds");
        this.commitProcessingFailures = metricsProvider.createCounter(
                "pangrova.index.commit.processing_failures",
                "Commit event processing failures", "failures");
        this.commitLatency = metricsProvider.createHistogram(
                "pangrova.index.commit.latency_ms",
                "Commit-to-build-trigger latency in milliseconds", "ms",
                List.of(10.0, 50.0, 100.0, 500.0, 1000.0, 5000.0));

        // Consistency
        this.consistencyRebuildTriggered = metricsProvider.createCounter(
                "pangrova.index.consistency.rebuild_triggered",
                "Consistency-driven rebuilds triggered", "rebuilds");
        this.consistencyLowCoverageDetected = metricsProvider.createCounter(
                "pangrova.index.consistency.low_coverage_detected",
                "Indexes detected with coverage below threshold", "indexes");
        this.consistencyCoverageRatio = metricsProvider.createHistogram(
                "pangrova.index.consistency.coverage_ratio",
                "Index coverage ratio at consistency check time", "ratio",
                List.of(0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 1.0));

        // Compaction (R11.5)
        this.compactionStaleEntries = metricsProvider.createCounter(
                "pangrova.index.compaction.stale_entries",
                "Index file entries marked stale after compaction", "entries");
    }

    // GC recording
    public void recordGcCycle(int retiredMappings, long artifactsReclaimed, int purgedIndexes) {
        if (artifactsReclaimed > 0) {
            gcOrphanedFiles.add(artifactsReclaimed);
        }
        if (retiredMappings > 0) {
            gcRetiredMappings.add(retiredMappings);
        }
        if (purgedIndexes > 0) {
            gcPurgedIndexes.add(purgedIndexes);
        }
    }

    public void recordGcSweep(int mappingPages, int mappingRows, int droppedPages) {
        if (mappingPages > 0) gcMappingPagesVisited.add(mappingPages);
        if (mappingRows > 0) gcMappingRowsVisited.add(mappingRows);
        if (droppedPages > 0) gcDroppedPagesVisited.add(droppedPages);
    }

    public void recordDroppedRetirement(int retired, int deferred, int failed) {
        if (retired > 0) gcDroppedMappingsRetired.add(retired);
        if (deferred > 0) gcDroppedDeferred.add(deferred);
        if (failed > 0) gcDroppedFailed.add(failed);
    }

    // Commit recording
    public void recordCommitEventReceived() {
        commitEventsReceived.add(1);
    }

    public void recordCommitEventDropped() {
        commitEventsDropped.add(1);
    }

    public void recordCommitBuildTriggered() {
        commitBuildsTriggered.add(1);
    }

    public void recordCommitBuildDeferred() {
        commitBuildsDeferred.add(1);
    }

    public void recordCommitProcessingFailure() {
        commitProcessingFailures.add(1);
    }

    public void recordCommitLatency(long durationMs) {
        commitLatency.record(durationMs);
    }

    // Consistency recording
    public void recordConsistencyRebuild() {
        consistencyRebuildTriggered.add(1);
    }

    public void recordLowCoverage(String indexId, double coverageRatio) {
        consistencyLowCoverageDetected.add(1);
        consistencyCoverageRatio.record(coverageRatio);
    }

    // Compaction recording (R11.5)
    public void recordCompactionStaleEntries(int count) {
        if (count > 0) {
            compactionStaleEntries.add(count);
        }
    }
}
