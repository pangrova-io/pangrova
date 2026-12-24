package org.pangrova.coordinator.worker;

import org.pangrova.scheduler.api.enums.HealthState;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.coordination.api.membership.WorkerShuffleDeployment;
import org.pangrova.coordination.api.membership.WorkerSnapshot;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for WorkerManager registry integration (write-through and loadFromRegistry).
 *
 * <p>Uses {@link InMemoryWorkerRegistry} — no mocks, no external dependencies.
 *
 * <p>Validates: Requirements 5.1-5.10
 */
class WorkerManagerRegistryTest {

    private static final long SUSPECT_MS = 20_000;
    private static final long DEAD_MS = 60_000;

    private InMemoryWorkerRegistry registry;
    private WorkerManager manager;

    @BeforeEach
    void setUp() {
        registry = new InMemoryWorkerRegistry();
        manager = new WorkerManager(SUSPECT_MS, DEAD_MS, registry);
    }

    // --- helpers ---

    private static WorkerInfo workerInfo(String id) {
        return workerInfo(id, null);
    }

    private static WorkerInfo workerInfo(String id, WorkerShuffleDeployment deployment) {
        return new WorkerInfo(
                id, "host-" + id, 8080, 9090, 0,
                HealthState.ACTIVE, MemoryPressure.NONE,
                0.1, 0, 1024L * 1024 * 1024,
                Instant.now(), 0.0, null,
                2, null, List.of(), null,
                TestWorkerInfoBuilder.canonicalInventory(), 8443,
                TestWorkerInfoBuilder.executionIdentity(id), deployment);
    }

    private static WorkerSnapshot workerSnapshot(String id, long lastHeartbeatMs) {
        return new WorkerSnapshot(
                id, "host-" + id, 8080, 9090,
                2, null, List.of(),
                "NONE", 0.1, 0, 1024L * 1024 * 1024,
                lastHeartbeatMs, lastHeartbeatMs, 0, null,
                org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.encode(
                        TestWorkerInfoBuilder.canonicalInventory()), 8443,
                "00000000-0000-0000-0000-0000000000d1", "00000000-0000-0000-0000-0000000000e1");
    }

    @Test
    void recoveryAndHeartbeatRequireAnInstalledMatchingShuffleDeployment() {
        var remote = new WorkerShuffleDeployment("REMOTE", "pangrova");
        var direct = new WorkerShuffleDeployment("NATIVE", null);
        var worker = workerInfo("w-shuffle", remote);
        new WorkerManager(SUSPECT_MS, DEAD_MS, registry, remote).registerWorker(worker);
        var snapshot = registry.getWorker(worker.workerId()).orElseThrow();
        assertThat(snapshot.shuffleDeployment()).isEqualTo(remote);
        var recovered = new WorkerManager(SUSPECT_MS, DEAD_MS, registry, direct);
        recovered.loadFromRegistry();
        assertThat(recovered.getActiveWorkers()).isEmpty();
        assertThat(recovered.onHeartbeat(snapshot.registrationIdentity(),
                new WorkerManager.HeartbeatData(MemoryPressure.NONE, 0, 0, 100)))
                .isEqualTo(org.pangrova.coordination.api.enums.WorkerHeartbeatStatus.REGISTRATION_REQUIRED);
        assertThat(recovered.getActiveWorkers()).isEmpty();
        var matching = new WorkerManager(SUSPECT_MS, DEAD_MS, registry, remote);
        matching.loadFromRegistry();
        assertThat(matching.getWorker(worker.workerId()).shuffleDeployment()).isEqualTo(remote);

        new WorkerManager(SUSPECT_MS, DEAD_MS, registry, direct).registerWorker(workerInfo("w-shuffle", direct));
        matching.loadFromRegistry();
        assertThat(matching.getActiveWorkers()).isEmpty();
    }

    @Test
    void durablePeerRefreshReplacesExactStaticProjectionAndOldPrivateRoute() throws Exception {
        var source = org.pangrova.coordinator.testinfra.SharedPostgresContainer.migratedDataSource("worker_static_refresh");
        var firstRegistry = new org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry(source);
        var secondRegistry = new org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry(source);
        var first = new WorkerManager(SUSPECT_MS, DEAD_MS, firstRegistry);
        var second = new WorkerManager(SUSPECT_MS, DEAD_MS, secondRegistry);
        var initial = workerInfo("w-refresh");
        first.registerWorker(initial);
        var retained = first.getWorker(initial.workerId());
        assertThat(first.readyForPrivateControl(retained)).isTrue();
        var originalInventory = initial.capabilityInventory();
        var inventory = originalInventory.toBuilder().setProtocol(originalInventory.getProtocol().toBuilder()
                .setRolloutEpoch("registry-refresh-fixture")).build();
        var updated = new WorkerInfo(initial.workerId(), "new-worker.test", 8181, 9191, 9393,
                HealthState.ACTIVE, MemoryPressure.NONE, 0, 0, 2048, Instant.now(), 0, null, 2,
                "new-rack", List.of("new-locality"), null, inventory, 9443,
                initial.workerExecutionIdentity(), initial.shuffleDeployment());
        assertThat(second.refreshWorker(updated)).isTrue();
        assertThat(first.readyForPrivateControl(retained)).isFalse();
        var expected = firstRegistry.getWorker(initial.workerId()).orElseThrow().registrationIdentity();
        assertThat(first.onHeartbeat(expected, new WorkerManager.HeartbeatData(MemoryPressure.LOW, .4, 2, 512)))
                .isEqualTo(org.pangrova.coordination.api.enums.WorkerHeartbeatStatus.ACCEPTED);
        var actual = first.getWorker(initial.workerId());
        assertThat(actual.workerExecutionIdentity()).isEqualTo(initial.workerExecutionIdentity());
        assertThat(actual.host()).isEqualTo(updated.host());
        assertThat(actual.httpPort()).isEqualTo(updated.httpPort());
        assertThat(actual.transportPort()).isEqualTo(updated.transportPort());
        assertThat(actual.resultServerPort()).isEqualTo(updated.resultServerPort());
        assertThat(actual.copyTaskTlsPort()).isEqualTo(updated.copyTaskTlsPort());
        assertThat(actual.rackId()).isEqualTo(updated.rackId());
        assertThat(actual.dataLocality()).isEqualTo(updated.dataLocality());
        assertThat(actual.capabilityInventory()).isEqualTo(inventory);
        assertThat(actual.inFlightTaskCount()).isEqualTo(2);
        assertThat(first.readyForPrivateControl(retained)).isFalse();
        assertThat(first.readyForPrivateControl(actual)).isTrue();

        assertThat(first.decommission(initial.workerId())).isTrue();
        var another = new WorkerInfo(initial.workerId(), "newer-worker.test", 8282, 9292, 9494,
                HealthState.ACTIVE, MemoryPressure.NONE, 0, 0, 2048, Instant.now(), 0, null, 2,
                null, List.of(), null, originalInventory, 9555, initial.workerExecutionIdentity(),
                initial.shuffleDeployment());
        assertThat(second.refreshWorker(another)).isTrue();
        first.loadFromRegistry();
        var decommissioned = first.getWorker(initial.workerId());
        assertThat(decommissioned.host()).isEqualTo(another.host());
        assertThat(decommissioned.copyTaskTlsPort()).isEqualTo(another.copyTaskTlsPort());
        assertThat(decommissioned.capabilityInventory()).isEqualTo(originalInventory);
        assertThat(decommissioned.healthState()).isEqualTo(HealthState.DECOMMISSIONING);
        assertThat(first.getActiveWorkers()).isEmpty();
    }

    @Test
    void durableAbsenceRemovesOnlyKnownStaleLocalProjectionButUnknownDoesNot() throws Exception {
        var source = org.pangrova.coordinator.testinfra.SharedPostgresContainer.migratedDataSource("worker_absence_refresh");
        var selected = new org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry(source);
        var peer = new org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry(source);
        var unavailable = new java.util.concurrent.atomic.AtomicBoolean();
        var observed = (org.pangrova.persistence.coordination.api.membership.WorkerRegistry)
                java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),
                        new Class<?>[]{org.pangrova.persistence.coordination.api.membership.WorkerRegistry.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("getWorker") && unavailable.get()) {
                                throw new IllegalStateException("fixture registry unavailable");
                            }
                            try {
                                return method.invoke(selected, args);
                            } catch (java.lang.reflect.InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
        var manager = new WorkerManager(SUSPECT_MS, DEAD_MS, observed);
        var worker = workerInfo("w-withdrawn");
        manager.registerWorker(worker);
        var stale = manager.getWorker(worker.workerId());
        var expected = peer.getWorker(worker.workerId()).orElseThrow().registrationIdentity();
        assertThat(peer.unregister(expected)).isTrue();
        assertThat(manager.readyForPrivateControl(stale)).isFalse();
        unavailable.set(true);
        assertThatThrownBy(() -> manager.readyForPrivateControl(stale)).hasMessageContaining("registry unavailable");
        var report = new WorkerManager.HeartbeatData(MemoryPressure.NONE, 0, 0, 1024);
        assertThatThrownBy(() -> manager.onHeartbeat(expected, report)).hasMessageContaining("registry unavailable");
        assertThat(manager.getWorker(worker.workerId())).isSameAs(stale);
        unavailable.set(false);
        assertThat(manager.onHeartbeat(expected, report))
                .isEqualTo(org.pangrova.coordination.api.enums.WorkerHeartbeatStatus.REGISTRATION_REQUIRED);
        assertThat(manager.getWorker(worker.workerId())).isNull();
        assertThat(manager.getActiveWorkers()).isEmpty();
        assertThat(manager.readyForPrivateControl(stale)).isFalse();
    }

    @Test
    void restoredWorkerRequiresCurrentHeartbeatBeforePrivateControl() {
        var original = workerSnapshot("restored", System.currentTimeMillis() - 1000);
        registry.register(original);
        manager.loadFromRegistry();
        var restored = manager.getWorker("restored");
        assertThat(manager.readyForPrivateControl(restored)).isFalse();
        manager.onHeartbeat(original.registrationIdentity(),
                new WorkerManager.HeartbeatData(MemoryPressure.NONE, 0, 0, 100));
        var current = manager.getWorker("restored");
        assertThat(manager.readyForPrivateControl(current)).isTrue();
        manager.removeWorker("restored");
        assertThat(manager.readyForPrivateControl(current)).isFalse();
    }

    // --- test cases ---

    /**
     * Req 5.3: registerWorker() writes through to registry.
     */
    @Test
    void registerWorkerWritesThroughToRegistry() {
        WorkerInfo info = workerInfo("w-1");

        manager.registerWorker(info);

        assertThat(registry.getWorker("w-1")).isPresent();
        WorkerSnapshot snapshot = registry.getWorker("w-1").get();
        assertThat(snapshot.workerId()).isEqualTo("w-1");
        assertThat(snapshot.host()).isEqualTo("host-w-1");
        assertThat(snapshot.httpPort()).isEqualTo(8080);
        assertThat(snapshot.transportPort()).isEqualTo(9090);
        assertThat(snapshot.copyTaskTlsPort()).isEqualTo(8443);
        assertThat(snapshot.admissionDomainId()).isEqualTo(info.workerExecutionIdentity().admissionDomainId());
        assertThat(snapshot.incarnationId()).isEqualTo(info.workerExecutionIdentity().incarnationId());
    }

    /**
     * Req 5.4: onHeartbeat() writes through to registry, updating dynamic fields.
     */
    @Test
    void heartbeatWritesThroughToRegistry() {
        WorkerInfo info = workerInfo("w-2");
        manager.registerWorker(info);

        manager.onHeartbeat(new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity("w-2", manager.getWorker("w-2").workerExecutionIdentity().admissionDomainId(), manager.getWorker("w-2").workerExecutionIdentity().incarnationId()), new WorkerManager.HeartbeatData(
                MemoryPressure.LOW, 0.75, 5, 512L * 1024 * 1024));

        WorkerSnapshot snapshot = registry.getWorker("w-2").orElseThrow();
        assertThat(snapshot.memoryPressure()).isEqualTo("LOW");
        assertThat(snapshot.cpuUtilization()).isEqualTo(0.75);
        assertThat(snapshot.inFlightTaskCount()).isEqualTo(5);
        assertThat(snapshot.availableMemoryBytes()).isEqualTo(512L * 1024 * 1024);
        // static fields unchanged
        assertThat(snapshot.host()).isEqualTo("host-w-2");
        assertThat(snapshot.httpPort()).isEqualTo(8080);
        assertThat(snapshot.copyTaskTlsPort()).isEqualTo(8443);
        assertThat(snapshot.admissionDomainId()).isEqualTo(info.workerExecutionIdentity().admissionDomainId());
        assertThat(snapshot.incarnationId()).isEqualTo(info.workerExecutionIdentity().incarnationId());
        var after = manager.getWorker("w-2");
        assertThat(after.admittedInventory()).isSameAs(info.admittedInventory());
        assertThat(after.withHealthState(HealthState.SUSPECT).admittedInventory()).isSameAs(info.admittedInventory());
    }

    @Test
    void admittedInventoryStillRejectsAnInvalidPublication() {
        assertThatThrownBy(() -> new WorkerInfo.AdmittedInventory(
                org.pangrova.protocol.v2.CapabilityInventory.getDefaultInstance()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Req 5.5: removeWorker() writes through to registry.
     */
    @Test
    void removeWorkerWritesThroughToRegistry() {
        WorkerInfo info = workerInfo("w-3");
        manager.registerWorker(info);
        assertThat(registry.getWorker("w-3")).isPresent();

        manager.removeWorker("w-3");

        assertThat(registry.getWorker("w-3")).isEmpty();
    }

    /**
     * Req 5.6: loadFromRegistry() populates local cache from registry.
     */
    @Test
    void loadFromRegistryPopulatesLocalCache() {
        long now = System.currentTimeMillis();
        registry.register(workerSnapshot("w-10", now));
        registry.register(workerSnapshot("w-11", now));
        registry.register(workerSnapshot("w-12", now));

        assertThat(manager.getActiveWorkers()).isEmpty();

        manager.loadFromRegistry();

        List<WorkerInfo> active = manager.getActiveWorkers();
        assertThat(active).hasSize(3);
        assertThat(active).extracting(WorkerInfo::workerId)
                .containsExactlyInAnyOrder("w-10", "w-11", "w-12");
        assertThat(active).extracting(WorkerInfo::copyTaskTlsPort)
                .containsOnly(8443);
        assertThat(active).allSatisfy(worker -> {
            assertThat(worker.workerExecutionIdentity().admissionDomainId())
                    .isEqualTo("00000000-0000-0000-0000-0000000000d1");
            assertThat(worker.workerExecutionIdentity().incarnationId())
                    .isEqualTo("00000000-0000-0000-0000-0000000000e1");
        });
    }

    @Test
    void registryReloadRefreshesTheSameWorkerWithoutUndoingLocalDecommission() {
        WorkerInfo info = workerInfo("w-shared");
        manager.registerWorker(info);
        var peer = new WorkerManager(SUSPECT_MS, DEAD_MS, registry);
        peer.loadFromRegistry();
        assertThat(peer.decommission(info.workerId())).isTrue();

        var registered = registry.getWorker(info.workerId()).orElseThrow();
        manager.onHeartbeat(registered.registrationIdentity(),
                new WorkerManager.HeartbeatData(MemoryPressure.LOW, 0.75, 5, 512));
        var latest = registry.getWorker(info.workerId()).orElseThrow();

        peer.loadFromRegistry();
        WorkerInfo recovered = peer.getWorker(info.workerId());
        assertThat(recovered.workerExecutionIdentity()).isEqualTo(info.workerExecutionIdentity());
        assertThat(recovered.inFlightTaskCount()).isEqualTo(5);
        assertThat(recovered.availableMemoryBytes()).isEqualTo(512);
        assertThat(recovered.memoryPressure()).isEqualTo(MemoryPressure.LOW);
        assertThat(recovered.lastHeartbeat()).isEqualTo(Instant.ofEpochMilli(latest.lastHeartbeatMs()));
        assertThat(recovered.healthState()).isEqualTo(HealthState.DECOMMISSIONING);
        assertThat(peer.isDecommissionComplete(info.workerId())).isFalse();
    }

    /**
     * Req 5.7: expireStaleFromRegistry() delegates to registry.expireStale().
     */
    @Test
    void expireStaleFromRegistryDelegatesToRegistry() {
        long now = System.currentTimeMillis();
        long staleTime = now - DEAD_MS - 1000;
        registry.register(workerSnapshot("w-fresh", now));
        registry.register(workerSnapshot("w-stale-1", staleTime));
        registry.register(workerSnapshot("w-stale-2", staleTime));

        int expired = manager.expireStaleFromRegistry(Duration.ofMillis(DEAD_MS));

        assertThat(expired).isEqualTo(2);
        assertThat(registry.getWorker("w-fresh")).isPresent();
        assertThat(registry.getWorker("w-stale-1")).isEmpty();
        assertThat(registry.getWorker("w-stale-2")).isEmpty();
    }

    /**
     * Req 5.8: getActiveWorkers() reads from local cache, not DB round-trip.
     */
    @Test
    void getActiveWorkersReadsFromLocalCache() {
        manager.registerWorker(workerInfo("w-cached-1"));
        manager.registerWorker(workerInfo("w-cached-2"));

        // Add a worker directly to registry (bypassing WorkerManager)
        long now = System.currentTimeMillis();
        registry.register(workerSnapshot("w-registry-only", now));

        // getActiveWorkers reads local cache — should NOT include registry-only worker
        List<WorkerInfo> active = manager.getActiveWorkers();
        assertThat(active).hasSize(2);
        assertThat(active).extracting(WorkerInfo::workerId)
                .containsExactlyInAnyOrder("w-cached-1", "w-cached-2");
    }
}
