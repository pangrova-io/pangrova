package org.pangrova.indexing.build;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.config.BuildConfig;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.config.RuntimeConfig;
import org.pangrova.indexing.enums.IndexBuildOutcome;
import org.pangrova.indexing.storage.IndexStorageManager;
import org.pangrova.indexing.strategies.hash.provider.HashStrategyProvider;
import org.pangrova.indexing.strategies.hash.serializer.HashSerializer;
import org.pangrova.indexing.strategy.IndexEngineRegistry;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class IndexBuildAdmissionBoundTest {
    @TempDir Path root;

    @Test
    void deferredBuildsAreBoundedAndAdmissionClosesWhenTheQueueIsFull() throws Exception {
        try (var coordinator = coordinator(new BuildConfig(1, 1, 1, 2, 2))) {
            coordinator.pauseBuilds();
            assertThat(coordinator.canAdmitBuild("tenant")).isTrue();

            var first = coordinator.submitBuildTask(descriptor("first", "tenant"), List.of(), null, null, null);
            var second = coordinator.submitBuildTask(descriptor("second", "tenant"), List.of(), null, null, null);
            assertThat(first.isDone()).isFalse();
            assertThat(second.isDone()).isFalse();
            assertThat(coordinator.canAdmitBuild("tenant")).isFalse();

            var overflow = coordinator.submitBuildTask(descriptor("overflow", "tenant"), List.of(), null, null, null);
            assertThat(overflow.get(5, TimeUnit.SECONDS).outcome()).isEqualTo(IndexBuildOutcome.REJECTED);

            coordinator.resumePendingBuilds();
            assertThat(first.get(5, TimeUnit.SECONDS).outcome()).isEqualTo(IndexBuildOutcome.COMPLETED);
            assertThat(second.get(5, TimeUnit.SECONDS).outcome()).isEqualTo(IndexBuildOutcome.COMPLETED);
            assertThat(coordinator.canAdmitBuild("tenant")).isTrue();
        }
    }

    @Test
    void oneTenantCannotMonopolizeTheDeferralQueue() throws Exception {
        try (var coordinator = coordinator(new BuildConfig(1, 1, 1, 1, 4))) {
            coordinator.pauseBuilds();

            var tenantA = coordinator.submitBuildTask(descriptor("a-1", "tenant-a"), List.of(), null, null, null);
            assertThat(tenantA.isDone()).isFalse();
            assertThat(coordinator.canAdmitBuild("tenant-a")).isFalse();
            assertThat(coordinator.canAdmitBuild("tenant-b")).isTrue();

            var monopolized = coordinator.submitBuildTask(descriptor("a-2", "tenant-a"), List.of(), null, null, null);
            assertThat(monopolized.get(5, TimeUnit.SECONDS).outcome()).isEqualTo(IndexBuildOutcome.REJECTED);

            var tenantB = coordinator.submitBuildTask(descriptor("b-1", "tenant-b"), List.of(), null, null, null);
            assertThat(tenantB.isDone()).isFalse();

            coordinator.resumePendingBuilds();
            assertThat(tenantA.get(5, TimeUnit.SECONDS).outcome()).isEqualTo(IndexBuildOutcome.COMPLETED);
            assertThat(tenantB.get(5, TimeUnit.SECONDS).outcome()).isEqualTo(IndexBuildOutcome.COMPLETED);
        }
    }

    private IndexBuildCoordinator coordinator(BuildConfig build) {
        var serializer = new IndexSerializer(TypeSerializerRegistry.builder()
                .register(IndexType.HASH, new HashSerializer()).build(), true);
        var config = new IndexingConfig(root.toString(), true,
                new RuntimeConfig(build, null, null), null);
        return new IndexBuildCoordinator(new IndexBuildContext(config,
                new IndexEngineRegistry(List.of(new HashStrategyProvider())), new IndexStorageManager(),
                serializer), null);
    }

    private static IndexDescriptor descriptor(String indexId, String tenant) {
        Instant now = Instant.now();
        return new IndexDescriptor(indexId, indexId, "cat", "sch", "tbl", List.of("col"),
                IndexType.HASH, Map.of(), IndexState.BUILDING, null, 0, "", "", now, now, tenant);
    }
}
