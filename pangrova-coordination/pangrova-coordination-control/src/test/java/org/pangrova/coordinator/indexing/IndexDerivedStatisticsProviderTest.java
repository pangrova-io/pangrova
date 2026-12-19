package org.pangrova.coordinator.indexing;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;
import org.pangrova.persistence.indexing.api.metadata.ScalarSourceAuthority;
import org.pangrova.planner.api.statistics.ColumnStatistics;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class IndexDerivedStatisticsProviderTest {

    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");
    private static final String SNAPSHOT = "77";
    private static final String TENANT = "tenant-a";

    @Test
    void publishedGenerationWithoutDeletesReportsItsRowCount() {
        var store = store(List.of(descriptor(IndexState.READY, SNAPSHOT)),
                Optional.of(manifest(SNAPSHOT, 4321L)), false);
        var provider = provider(store, Optional.of(SNAPSHOT), false);

        Map<String, ColumnStatistics> statistics = provider.getIndexDerivedStatistics(TABLE);
        assertThat(statistics).containsOnlyKeys("value");
        assertThat(statistics.get("value").rowCount()).isEqualTo(4321L);
        assertThat(statistics.get("value").confidenceScore())
                .isEqualTo(IndexDerivedStatisticsProvider.CONFIDENCE);
    }

    @Test
    void snapshotWithDeletesReportsNothing() {
        var store = store(List.of(descriptor(IndexState.READY, SNAPSHOT)),
                Optional.of(manifest(SNAPSHOT, 4321L)), false);
        var provider = provider(store, Optional.of(SNAPSHOT), true);

        assertThat(provider.getIndexDerivedStatistics(TABLE)).isEmpty();
    }

    @Test
    void descriptorBoundToAnotherSnapshotReportsNothing() {
        var store = store(List.of(descriptor(IndexState.READY, "78")),
                Optional.of(manifest(SNAPSHOT, 4321L)), false);
        var provider = provider(store, Optional.of(SNAPSHOT), false);

        assertThat(provider.getIndexDerivedStatistics(TABLE)).isEmpty();
    }

    @Test
    void nonReadyDescriptorReportsNothing() {
        var store = store(List.of(descriptor(IndexState.BUILDING, SNAPSHOT)),
                Optional.of(manifest(SNAPSHOT, 4321L)), false);
        var provider = provider(store, Optional.of(SNAPSHOT), false);

        assertThat(provider.getIndexDerivedStatistics(TABLE)).isEmpty();
    }

    @Test
    void manifestBoundToAnotherSnapshotReportsNothing() {
        var store = store(List.of(descriptor(IndexState.READY, SNAPSHOT)),
                Optional.of(manifest("78", 4321L)), false);
        var provider = provider(store, Optional.of(SNAPSHOT), false);

        assertThat(provider.getIndexDerivedStatistics(TABLE)).isEmpty();
    }

    @Test
    void missingPlannedSnapshotOrMetadataReportsNothing() {
        var store = store(List.of(descriptor(IndexState.READY, SNAPSHOT)),
                Optional.of(manifest(SNAPSHOT, 4321L)), false);

        assertThat(provider(store, Optional.empty(), false).getIndexDerivedStatistics(TABLE)).isEmpty();
        assertThat(new IndexDerivedStatisticsProvider(store, TENANT,
                table -> Optional.of(SNAPSHOT), table -> Optional.empty())
                .getIndexDerivedStatistics(TABLE)).isEmpty();
    }

    @Test
    void lookupFailureReportsNothing() {
        var store = store(List.of(), Optional.empty(), true);
        var provider = provider(store, Optional.of(SNAPSHOT), false);

        assertThat(provider.getIndexDerivedStatistics(TABLE)).isEmpty();
    }

    @Test
    void resolvedStatisticsAreCachedPerTableAndSnapshot() {
        var reads = new AtomicInteger();
        var store = (IndexMetadataStore) Proxy.newProxyInstance(
                IndexMetadataStore.class.getClassLoader(),
                new Class<?>[] {IndexMetadataStore.class},
                (proxy, method, args) -> {
                    reads.incrementAndGet();
                    return switch (method.getName()) {
                        case "findIndexesByTable" -> List.of(descriptor(IndexState.READY, SNAPSHOT));
                        case "findActiveIndexGeneration" -> Optional.of(manifest(SNAPSHOT, 99L));
                        default -> throw new UnsupportedOperationException(method.getName());
                    };
                });
        var provider = provider(store, Optional.of(SNAPSHOT), false);

        assertThat(provider.getIndexDerivedStatistics(TABLE)).isNotEmpty();
        int afterFirst = reads.get();
        assertThat(provider.getIndexDerivedStatistics(TABLE)).isNotEmpty();
        assertThat(reads.get()).isEqualTo(afterFirst);
    }

    private static IndexDerivedStatisticsProvider provider(
            IndexMetadataStore store, Optional<String> snapshot, boolean appliesDeletes) {
        return new IndexDerivedStatisticsProvider(store, TENANT,
                table -> snapshot,
                table -> Optional.of(snapshotMetadata(appliesDeletes)));
    }

    private static SnapshotAwareMetadata snapshotMetadata(boolean appliesDeletes) {
        return (SnapshotAwareMetadata) Proxy.newProxyInstance(
                SnapshotAwareMetadata.class.getClassLoader(),
                new Class<?>[] {SnapshotAwareMetadata.class},
                (proxy, method, args) -> {
                    if ("snapshotAppliesDeletes".equals(method.getName())) {
                        return appliesDeletes;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private static IndexMetadataStore store(
            List<IndexDescriptor> descriptors, Optional<IndexGenerationManifest> manifest, boolean fail) {
        return (IndexMetadataStore) Proxy.newProxyInstance(
                IndexMetadataStore.class.getClassLoader(),
                new Class<?>[] {IndexMetadataStore.class},
                (proxy, method, args) -> {
                    if (fail) {
                        throw new IllegalStateException("metadata unavailable");
                    }
                    return switch (method.getName()) {
                        case "findIndexesByTable" -> descriptors;
                        case "findActiveIndexGeneration" -> manifest;
                        default -> throw new UnsupportedOperationException(method.getName());
                    };
                });
    }

    private static IndexDescriptor descriptor(IndexState state, String lastIndexedSnapshot) {
        return new IndexDescriptor("index-1", "by_value", "cat", "db", "items",
                List.of("value"), IndexType.BTREE, Map.of(), state, null, 1,
                SNAPSHOT, lastIndexedSnapshot, Instant.EPOCH, Instant.EPOCH, TENANT);
    }

    private static IndexGenerationManifest manifest(String sourceSnapshot, long rowCount) {
        var format = IndexGenerationFormat.currentScalar();
        var request = new IndexPublicationRequest("index-1", "source-1", "b".repeat(64), 1,
                sourceSnapshot, IndexType.BTREE.name(), format, 2L, Instant.EPOCH, Instant.EPOCH);
        return new IndexGenerationManifest("index-1", "source-1",
                Optional.of(ScalarSourceAuthority.of(request)), 1, sourceSnapshot,
                IndexType.BTREE.name(), format, 2L, rowCount, 4096L,
                "a".repeat(64), 1L, Instant.EPOCH);
    }
}
