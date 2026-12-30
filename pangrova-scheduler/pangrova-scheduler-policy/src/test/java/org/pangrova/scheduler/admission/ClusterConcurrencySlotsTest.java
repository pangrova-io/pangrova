package org.pangrova.scheduler.admission;

import org.pangrova.scheduler.api.resource.AdmissionRequest;
import org.pangrova.scheduler.api.resource.AdmissionRequest.TenantLimits;

import org.pangrova.persistence.coordination.api.admission.ClusterConcurrencySlots;
import org.pangrova.testing.testkit.coordination.admission.InMemoryClusterConcurrencySlots;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A-ADMISSION-01: verifies the atomic cluster-wide concurrency gate never oversubscribes a tenant's
 * limit, including under concurrent reservation from multiple "coordinators" sharing one store.
 */
class ClusterConcurrencySlotsTest {

    /** Independent scheduler clients. Durable slot ownership is exercised by MetaTenantSlotTest. */
    private static final class Endpoint {
        private final ClusterConcurrencySlots slots = new InMemoryClusterConcurrencySlots();
        private volatile boolean reachable = true;

        ClusterConcurrencySlots connect() {
            return new ClusterConcurrencySlots() {
                private ClusterConcurrencySlots authority() {
                    if (!reachable) throw new IllegalStateException("Slot authority unavailable");
                    return slots;
                }

                @Override public boolean tryReserve(String tenant, String query, int limit) {
                    return authority().tryReserve(tenant, query, limit);
                }

                @Override public int active(String tenant) {
                    return authority().active(tenant);
                }

                @Override public void release(String tenant, String query) {
                    authority().release(tenant, query);
                }
            };
        }
    }

    @Test
    void sharedReserveRespectsLimit() {
        ClusterConcurrencySlots slots = new Endpoint().connect();
        assertThat(slots.tryReserve("t", "q1", 2)).isTrue();
        assertThat(slots.tryReserve("t", "q2", 2)).isTrue();
        assertThat(slots.tryReserve("t", "q3", 2)).as("3rd exceeds limit 2").isFalse();
        assertThat(slots.active("t")).isEqualTo(2);
    }

    @Test
    void sharedReleaseFreesSlot() {
        ClusterConcurrencySlots slots = new Endpoint().connect();
        assertThat(slots.tryReserve("t", "q1", 1)).isTrue();
        assertThat(slots.tryReserve("t", "q2", 1)).as("at limit").isFalse();
        slots.release("t", "q1");
        assertThat(slots.active("t")).isZero();
        assertThat(slots.tryReserve("t", "q2", 1)).as("slot freed after release").isTrue();
    }

    @Test
    void sharedConcurrentReservesFromTwoCoordinatorsNeverOversell() throws InterruptedException {
        // Two coordinators sharing ONE store burst-admit; the atomic gate must cap total at the limit.
        var shared = new Endpoint();
        ClusterConcurrencySlots coordA = shared.connect();
        ClusterConcurrencySlots coordB = shared.connect();
        int limit = 5;
        int threads = 24;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger reserved = new AtomicInteger();
        try {
            for (int i = 0; i < threads; i++) {
                ClusterConcurrencySlots coord = (i % 2 == 0) ? coordA : coordB;
                String queryId = "q" + i;
                pool.submit(() -> {
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    if (coord.tryReserve("t", queryId, limit)) {
                        reserved.incrementAndGet();
                    }
                });
            }
            start.countDown();
            pool.shutdown();
            assertThat(pool.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
        } finally {
            pool.shutdownNow();
        }
        assertThat(reserved.get()).as("no cross-coordinator oversell").isEqualTo(limit);
        assertThat(coordA.active("t")).as("store reflects exactly the limit").isEqualTo(limit);
    }

    @Test
    void inMemoryReserveRespectsLimitAndRelease() {
        ClusterConcurrencySlots slots = new InMemoryClusterConcurrencySlots();
        assertThat(slots.tryReserve("t", "q1", 1)).isTrue();
        assertThat(slots.tryReserve("t", "q2", 1)).isFalse();
        slots.release("t", "q1");
        assertThat(slots.tryReserve("t", "q2", 1)).isTrue();
        assertThat(slots.active("t")).isEqualTo(1);
    }

    @Test
    void inMemoryConcurrentReservesNeverOversell() throws InterruptedException {
        ClusterConcurrencySlots slots = new InMemoryClusterConcurrencySlots();
        int limit = 3;
        int threads = 32;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger reserved = new AtomicInteger();
        try {
            for (int i = 0; i < threads; i++) {
                String queryId = "q" + i;
                pool.submit(() -> {
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    if (slots.tryReserve("t", queryId, limit)) {
                        reserved.incrementAndGet();
                    }
                });
            }
            start.countDown();
            pool.shutdown();
            assertThat(pool.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
        } finally {
            pool.shutdownNow();
        }
        assertThat(reserved.get()).isEqualTo(limit);
    }

    @Test
    void replacementClientCanReleaseOnlyTheExactReservation() {
        var source = new Endpoint();
        var original = source.connect();
        assertThat(original.tryReserve("t", "q1", 2)).isTrue();
        assertThat(original.tryReserve("t", "q2", 2)).isTrue();
        var restarted = source.connect();

        assertThat(restarted.tryReserve("t", "q1", 2)).isTrue();
        restarted.release("t", "unknown");
        restarted.release("another-tenant", "q1");
        assertThat(restarted.active("t")).isEqualTo(2);
        restarted.release("t", "q1");
        restarted.release("t", "q1");
        assertThat(original.active("t")).isEqualTo(1);
        assertThat(original.tryReserve("t", "q3", 2)).isTrue();
        assertThat(original.tryReserve("t", "q4", 2)).isFalse();
    }

    @Test
    void queryIdentityCannotBeReservedForTwoTenants() {
        for (var slots : java.util.List.of(new InMemoryClusterConcurrencySlots(),
                new Endpoint().connect())) {
            assertThat(slots.tryReserve("first", "query", 2)).isTrue();
            assertThat(slots.tryReserve("second", "query", 2)).isFalse();
            slots.release("second", "query");
            assertThat(slots.active("first")).isEqualTo(1);
            assertThat(slots.active("second")).isZero();
        }
    }

    @Test
    void backendFailureIsNotZeroUsageOrSuccessfulRelease() {
        var source = new Endpoint();
        var slots = source.connect();
        assertThat(slots.tryReserve("t", "query", 1)).isTrue();
        source.reachable = false;
        try {
            assertThatThrownBy(() -> slots.active("t")).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> slots.release("t", "query")).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> slots.tryReserve("t", "another-query", 1))
                    .isInstanceOf(IllegalStateException.class);
        } finally {
            source.reachable = true;
        }
        assertThat(slots.active("t")).isEqualTo(1);
        slots.release("t", "query");
        assertThat(slots.active("t")).isZero();
    }

    @Test
    void controllerKeepsTheExactOwnerWhenBackendReleaseFails() {
        var source = new Endpoint();
        var slots = source.connect();
        var controller = controller(slots);
        assertThat(controller.admit(request("query")).isAdmitted()).isTrue();
        source.reachable = false;
        try {
            assertThatThrownBy(() -> controller.release("query", "t")).isInstanceOf(IllegalStateException.class);
        } finally {
            source.reachable = true;
        }
        assertThat(controller.admittedCount("t")).isEqualTo(1);
        controller.release("unknown-query", "t");
        assertThat(controller.admittedCount("t")).isEqualTo(1);
        controller.release("query", "t");
        controller.release("query", "t");
        assertThat(controller.admittedCount("t")).isZero();
    }

    @Test
    void replacementControllerCanReturnOnlyThePersistedQueryReservation() {
        var source = new Endpoint();
        var original = controller(source.connect());
        assertThat(original.admit(request("first")).isAdmitted()).isTrue();
        assertThat(original.admit(request("second")).isAdmitted()).isTrue();
        var replacement = controller(source.connect());

        replacement.release("first", "wrong-tenant");
        replacement.release("unknown-query", "t");
        assertThat(replacement.admittedCount("t")).isEqualTo(2);
        replacement.release("first", "t");
        replacement.release("first", "t");
        assertThat(original.admittedCount("t")).isEqualTo(1);
        original.release("first", "t");
        assertThat(replacement.admittedCount("t")).isEqualTo(1);
        replacement.release("second", "t");
        assertThat(original.admittedCount("t")).isZero();
    }

    private static AdmissionRequest request(String queryId) {
        return AdmissionRequest.of("t", "default", queryId, new TenantLimits(1000, 2));
    }

    private static TenantQuotaAdmissionController controller(ClusterConcurrencySlots slots) {
        return new TenantQuotaAdmissionController(null, slots);
    }
}
