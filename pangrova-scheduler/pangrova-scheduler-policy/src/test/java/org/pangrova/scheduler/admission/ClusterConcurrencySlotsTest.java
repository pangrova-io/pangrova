package org.pangrova.scheduler.admission;

import org.pangrova.scheduler.api.resource.AdmissionRequest;
import org.pangrova.scheduler.api.resource.AdmissionRequest.TenantLimits;

import org.pangrova.persistence.coordination.api.admission.ClusterConcurrencySlots;
import org.pangrova.testing.testkit.coordination.admission.InMemoryClusterConcurrencySlots;

import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.pangrova.testing.testkit.ContainerTestBase;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.testing.testkit.coordination.admission.PostgresSlotFixture;

/**
 * A-ADMISSION-01: verifies the atomic cluster-wide concurrency gate never oversubscribes a tenant's
 * limit, including under concurrent reservation from multiple "coordinators" sharing one store.
 */
class ClusterConcurrencySlotsTest extends ContainerTestBase {

    private static DataSource postgres(String name) {
        try {
            return org.pangrova.testing.testkit.postgres.MigratedPostgres.create();
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to create isolated test schema", e);
        }
    }

    @Test
    void jdbcReserveRespectsLimit() {
        ClusterConcurrencySlots slots = new PostgresSlotFixture(
                postgres("slots_limit"));
        assertThat(slots.tryReserve("t", "q1", 2)).isTrue();
        assertThat(slots.tryReserve("t", "q2", 2)).isTrue();
        assertThat(slots.tryReserve("t", "q3", 2)).as("3rd exceeds limit 2").isFalse();
        assertThat(slots.active("t")).isEqualTo(2);
    }

    @Test
    void jdbcReleaseFreesSlot() {
        ClusterConcurrencySlots slots = new PostgresSlotFixture(
                postgres("slots_release"));
        assertThat(slots.tryReserve("t", "q1", 1)).isTrue();
        assertThat(slots.tryReserve("t", "q2", 1)).as("at limit").isFalse();
        slots.release("t", "q1");
        assertThat(slots.active("t")).isZero();
        assertThat(slots.tryReserve("t", "q2", 1)).as("slot freed after release").isTrue();
    }

    @Test
    void jdbcConcurrentReservesFromTwoCoordinatorsNeverOversell() throws InterruptedException {
        // Two coordinators sharing ONE store burst-admit; the atomic gate must cap total at the limit.
        DataSource shared = postgres("slots_concurrent");
        ClusterConcurrencySlots coordA = new PostgresSlotFixture(shared);
        ClusterConcurrencySlots coordB = new PostgresSlotFixture(shared);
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
    void restartedJdbcOwnerCanReleaseOnlyTheExactReservation() {
        var source = postgres("restarted_owner");
        var original = new PostgresSlotFixture(source);
        assertThat(original.tryReserve("t", "q1", 2)).isTrue();
        assertThat(original.tryReserve("t", "q2", 2)).isTrue();
        var restarted = new PostgresSlotFixture(source);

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
                new PostgresSlotFixture(postgres("identity_mismatch")))) {
            assertThat(slots.tryReserve("first", "query", 2)).isTrue();
            assertThat(slots.tryReserve("second", "query", 2)).isFalse();
            slots.release("second", "query");
            assertThat(slots.active("first")).isEqualTo(1);
            assertThat(slots.active("second")).isZero();
        }
    }

    @Test
    void backendFailureIsNotZeroUsageOrSuccessfulRelease() {
        var source = (PGSimpleDataSource) postgres("backend_auth_failure");
        var slots = new PostgresSlotFixture(source);
        assertThat(slots.tryReserve("t", "query", 1)).isTrue();
        var password = source.getPassword();
        source.setPassword("invalid-password");
        try {
            assertThatThrownBy(() -> slots.active("t")).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> slots.release("t", "query")).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> slots.tryReserve("t", "another-query", 1))
                    .isInstanceOf(IllegalStateException.class);
        } finally {
            source.setPassword(password);
        }
        assertThat(slots.active("t")).isEqualTo(1);
        slots.release("t", "query");
        assertThat(slots.active("t")).isZero();
    }

    @Test
    void controllerKeepsTheExactOwnerWhenBackendReleaseFails() {
        var source = (PGSimpleDataSource) postgres("controller_release_retry");
        var slots = new PostgresSlotFixture(source);
        var controller = controller(slots);
        assertThat(controller.admit(request("query")).isAdmitted()).isTrue();
        var password = source.getPassword();
        source.setPassword("invalid-password");
        try {
            assertThatThrownBy(() -> controller.release("query", "t")).isInstanceOf(IllegalStateException.class);
        } finally {
            source.setPassword(password);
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
        var source = postgres("controller_replacement");
        var original = controller(new PostgresSlotFixture(source));
        assertThat(original.admit(request("first")).isAdmitted()).isTrue();
        assertThat(original.admit(request("second")).isAdmitted()).isTrue();
        var replacement = controller(new PostgresSlotFixture(source));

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
