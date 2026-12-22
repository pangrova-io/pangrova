package org.pangrova.worker.bootstrap.phase;

import org.pangrova.config.file.FileStorageConfig;

import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs;
import org.pangrova.worker.cache.RecentFileAccessTracker;
import org.pangrova.protocol.rest.worker.HeartbeatRequest;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * F-WORKER-MEM-02: Verifies the heartbeat cache-locality wiring.
 *
 * <p>The heartbeat payload must carry recently-accessed file paths from
 * {@link RecentFileAccessTracker} so the coordinator scheduler can route
 * splits to workers that have warm cache state.</p>
 */
class HeartbeatCacheLocalityTest {
    private final java.util.List<org.pangrova.worker.task.TaskManager> managers = new java.util.ArrayList<>();

    private WorkerComponentRefs newRefs() {
        var refs = new WorkerComponentRefs();
        var manager = org.pangrova.worker.task.TaskManager.forHttpWiringOnly();
        managers.add(manager);
        refs.setTaskManager(manager);
        return refs;
    }

    @org.junit.jupiter.api.AfterEach
    void closeManagers() { managers.forEach(org.pangrova.worker.task.TaskManager::close); }


    @Test
    void heartbeatAdvertisesTheTighterNativeNodeBudget() {
        var arbitrator = new org.pangrova.worker.resource.memory.MemoryArbitrator(1024, 0);
        var node = new org.pangrova.worker.resource.memory.RootMemoryPool("heartbeat-root", 768)
                .createNodePool("heartbeat-node", 768);
        var refs = newRefs();
        refs.setNodeMemoryPool(node);
        refs.setResourceManager(new org.pangrova.worker.resource.ResourceManager(
                arbitrator, new org.pangrova.worker.resource.thread.ThreadBudgetTracker(2, 1, 1),
                new org.pangrova.worker.resource.spill.SpillManager()));
        assertThat(node.tryReserve(256)).isEqualTo(256);

        HeartbeatRequest payload = WorkerHeartbeatBootstrap.collectHeartbeatRequest(
                WorkerBootstrapConfig.withDefaults("heartbeat-budget"), refs);

        assertThat(payload.availableMemoryBytes()).isEqualTo(512);
        node.free(256);
    }

    @Test
    void heartbeatPayloadCarriesCachedFilePathsFromTracker() {
        RecentFileAccessTracker tracker = new RecentFileAccessTracker();
        tracker.recordAccess("/data/iceberg/t1/data/00001.parquet");
        tracker.recordAccess("/data/iceberg/t1/data/00002.parquet");
        tracker.recordAccess("/data/iceberg/t2/data/00003.parquet");

        WorkerComponentRefs refs = newRefs();
        refs.setRecentFileAccessTracker(tracker);

        WorkerBootstrapConfig config = new WorkerBootstrapConfig(
                "w-test", 0, 0, "http://coordinator:8080", 5000,
                false, null,
                null, 300, false,
                new WorkerBootstrapConfig.RegistrationRetryConfig(3, 1000, 5000),
                null, null, null,
                null,
                null, null, null, null, org.pangrova.testing.nativefixture.TestShuffleServiceConfig.admissionDirectory(),
                FileStorageConfig.unconfigured());

        HeartbeatRequest payload = WorkerHeartbeatBootstrap.collectHeartbeatRequest(config, refs);

        assertThat(payload.cachedFilePaths()).containsExactly(
                "/data/iceberg/t1/data/00001.parquet",
                "/data/iceberg/t1/data/00002.parquet",
                "/data/iceberg/t2/data/00003.parquet");
    }

    @Test
    void heartbeatPayloadReturnsEmptyListWhenTrackerIsNull() {
        WorkerComponentRefs refs = newRefs();
        // recentFileAccessTracker left null — simulates pre-F-CHAIN-CACHE-02 worker

        WorkerBootstrapConfig config = new WorkerBootstrapConfig(
                "w-test", 0, 0, "http://coordinator:8080", 5000,
                false, null,
                null, 300, false,
                new WorkerBootstrapConfig.RegistrationRetryConfig(3, 1000, 5000),
                null, null, null,
                null,
                null, null, null, null, org.pangrova.testing.nativefixture.TestShuffleServiceConfig.admissionDirectory(),
                FileStorageConfig.unconfigured());

        HeartbeatRequest payload = WorkerHeartbeatBootstrap.collectHeartbeatRequest(config, refs);

        assertThat(payload.cachedFilePaths()).isEmpty();
    }

    @Test
    void heartbeatPayloadCarriesObservedCpuUtilization() {
        WorkerComponentRefs refs = newRefs();
        WorkerBootstrapConfig config = WorkerBootstrapConfig.withDefaults("heartbeat-cpu");

        HeartbeatRequest payload = WorkerHeartbeatBootstrap.collectHeartbeatRequest(
                config, refs, () -> 0.375);

        assertThat(payload.cpuUtilization()).isEqualTo(0.375);
    }

    @Test
    void heartbeatRegistrationAdvertisesBoundTransportPort() {
        WorkerComponentRefs refs = newRefs();
        refs.setResultServerPort(41337);
        refs.setNativeCapabilityInventory(org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.encode(
                org.pangrova.testing.testkit.function.ActualNativeCatalogue.inventory()));
        WorkerBootstrapConfig config = WorkerBootstrapConfig.withDefaults("heartbeat-registration");

        var request = WorkerHeartbeatBootstrap.registrationRequest(config, refs);

        assertThat(request.resultServerPort()).isEqualTo(41337);
        assertThat(request.transportPort()).isEqualTo(41337);
    }

    @Test
    void heartbeatPayloadRejectsInvalidCpuSample() {
        WorkerComponentRefs refs = newRefs();
        WorkerBootstrapConfig config = WorkerBootstrapConfig.withDefaults("heartbeat-cpu-invalid");

        assertThatThrownBy(() -> WorkerHeartbeatBootstrap.collectHeartbeatRequest(
                config, refs, () -> Double.NaN))
                .isInstanceOf(IllegalArgumentException.class);
    }

}
