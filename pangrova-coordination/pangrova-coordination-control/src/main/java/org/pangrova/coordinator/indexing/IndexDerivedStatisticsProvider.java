package org.pangrova.coordinator.indexing;

import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.planner.api.statistics.ColumnStatistics;
import org.pangrova.planner.cost.IndexStatisticsProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * Reports index-derived row counts for tables whose published generation is bound to the planned
 * snapshot and whose snapshot removes no rows from its data files.
 *
 * <p>Index builds read physical data files, so their row counts are pre-delete. The provider
 * therefore returns nothing whenever deletions cannot be ruled out, when no generation is bound to
 * the planned snapshot, or when any lookup fails.</p>
 */
public final class IndexDerivedStatisticsProvider implements IndexStatisticsProvider {

    private static final Logger LOG = LoggerFactory.getLogger(IndexDerivedStatisticsProvider.class);
    static final int MAX_CACHED_TABLES = 4096;
    static final double CONFIDENCE = 0.9;

    private final IndexMetadataStore metadataStore;
    private final String tenantId;
    private final Function<QualifiedTableName, Optional<String>> plannedSnapshot;
    private final Function<QualifiedTableName, Optional<SnapshotAwareMetadata>> snapshotMetadata;
    private final ConcurrentHashMap<String, Map<String, ColumnStatistics>> cache = new ConcurrentHashMap<>();
    private final AtomicInteger reserved = new AtomicInteger();

    /**
     * Creates a provider bound to one tenant and one planned snapshot resolution.
     *
     * @param metadataStore    published index metadata
     * @param tenantId         tenant that owns the planned query
     * @param plannedSnapshot  resolves the snapshot the planner will read for a table
     * @param snapshotMetadata resolves the connector snapshot facts for a table
     */
    public IndexDerivedStatisticsProvider(
            IndexMetadataStore metadataStore,
            String tenantId,
            Function<QualifiedTableName, Optional<String>> plannedSnapshot,
            Function<QualifiedTableName, Optional<SnapshotAwareMetadata>> snapshotMetadata) {
        this.metadataStore = java.util.Objects.requireNonNull(metadataStore, "metadataStore");
        this.tenantId = java.util.Objects.requireNonNull(tenantId, "tenantId");
        this.plannedSnapshot = java.util.Objects.requireNonNull(plannedSnapshot, "plannedSnapshot");
        this.snapshotMetadata = java.util.Objects.requireNonNull(snapshotMetadata, "snapshotMetadata");
    }

    @Override
    public Map<String, ColumnStatistics> getIndexDerivedStatistics(QualifiedTableName tableName) {
        try {
            String snapshot = plannedSnapshot.apply(tableName).orElse(null);
            if (snapshot == null) {
                return Map.of();
            }
            String key = tableName + "@" + snapshot;
            Map<String, ColumnStatistics> cached = cache.get(key);
            if (cached != null) {
                return cached;
            }
            Map<String, ColumnStatistics> resolved = resolve(tableName, snapshot);
            if (!resolved.isEmpty()) {
                cacheResolved(key, resolved);
            }
            return resolved;
        } catch (RuntimeException failure) {
            LOG.warn("event=index_derived_statistics_unavailable table={} error={}",
                    tableName, failure.getMessage());
            return Map.of();
        }
    }

    private Map<String, ColumnStatistics> resolve(QualifiedTableName tableName, String snapshot) {
        SnapshotAwareMetadata metadata = snapshotMetadata.apply(tableName).orElse(null);
        if (metadata == null || metadata.snapshotAppliesDeletes(snapshot)) {
            return Map.of();
        }
        Map<String, ColumnStatistics> statistics = new HashMap<>();
        for (IndexDescriptor index : metadataStore.findIndexesByTable(
                tenantId, tableName.catalog(), tableName.schema(), tableName.table())) {
            if (index.state() != IndexState.READY || !snapshot.equals(index.lastIndexedSnapshotId())) {
                continue;
            }
            IndexGenerationManifest manifest =
                    metadataStore.findActiveIndexGeneration(index.indexId()).orElse(null);
            if (manifest == null || !snapshot.equals(manifest.sourceSnapshot()) || manifest.rowCount() <= 0) {
                continue;
            }
            for (String column : index.columnNames()) {
                statistics.putIfAbsent(column, new ColumnStatistics(
                        manifest.rowCount(), -1L, null, null, -1L, -1.0d,
                        Optional.empty(), CONFIDENCE));
            }
        }
        return Map.copyOf(statistics);
    }

    private void cacheResolved(String key, Map<String, ColumnStatistics> resolved) {
        if (cache.containsKey(key)) {
            return;
        }
        while (true) {
            int current = reserved.get();
            if (current >= MAX_CACHED_TABLES) {
                return;
            }
            if (reserved.compareAndSet(current, current + 1)) {
                break;
            }
        }
        if (cache.putIfAbsent(key, resolved) != null) {
            reserved.decrementAndGet();
        }
    }
}
