package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Inspect the thread and work of the actual leader-gated Meta discovery scheduler. */
class CatalogMaintenanceLifecycleTest {
    @Test
    void bootstrapShutdownJoinsTheOriginalDiscoveryThread() throws Exception {
        var observed = new AtomicReference<Thread>();
        try (var modules = new ModuleIntegrationBootstrap()) {
            modules.catalogMaintenance().setQualityDiscovery(() -> observed.set(Thread.currentThread()));
            modules.onLeaderElected();
            await().atMost(Duration.ofSeconds(5)).until(() -> observed.get() != null);
            var thread = observed.get();
            assertThat(thread.isAlive()).isTrue();
            modules.close();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(thread.isAlive()).isFalse());
            modules.close();
            assertThat(thread.isAlive()).isFalse();
        }
    }

    @Test
    void successiveLeadershipTermsOwnOneDiscoveryTaskAndReleaseTheExecutor() throws Exception {
        var executor = new java.util.concurrent.ScheduledThreadPoolExecutor(1);
        executor.setRemoveOnCancelPolicy(true);
        try (var modules = new ModuleIntegrationBootstrap(executor)) {
            var calls = new java.util.concurrent.LinkedBlockingQueue<Thread>();
            modules.catalogMaintenance().setQualityDiscovery(() -> calls.add(Thread.currentThread()));
            modules.onLeaderElected();
            modules.onLeaderElected();
            assertThat(calls.poll(5, TimeUnit.SECONDS)).isNotNull();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(executor.getQueue()).hasSize(1));
            assertThat(calls).isEmpty();
            modules.onLeadershipLost();
            assertThat(executor.getQueue()).isEmpty();
            modules.onLeaderElected();
            assertThat(calls.poll(5, TimeUnit.SECONDS)).isNotNull();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(executor.getQueue()).hasSize(1));
            assertThat(calls).isEmpty();
        }
        assertThat(executor.isTerminated()).isTrue();
    }

    @Test
    void electionCanBeRetriedAfterTheCatalogSchedulerRejectsStartup() throws Exception {
        var rejectFirst = new java.util.concurrent.atomic.AtomicBoolean(true);
        var executor = new java.util.concurrent.ScheduledThreadPoolExecutor(1) {
            @Override
            public java.util.concurrent.ScheduledFuture<?> scheduleWithFixedDelay(Runnable action,
                    long initialDelay, long delay, java.util.concurrent.TimeUnit unit) {
                if (rejectFirst.getAndSet(false)) throw new java.util.concurrent.RejectedExecutionException("injected");
                return super.scheduleWithFixedDelay(action, initialDelay, delay, unit);
            }
        };
        executor.setRemoveOnCancelPolicy(true);
        try (var modules = new ModuleIntegrationBootstrap(executor)) {
            var calls = new java.util.concurrent.LinkedBlockingQueue<Thread>();
            modules.catalogMaintenance().setQualityDiscovery(() -> calls.add(Thread.currentThread()));
            org.assertj.core.api.Assertions.assertThatThrownBy(modules::onLeaderElected)
                    .isInstanceOf(java.util.concurrent.RejectedExecutionException.class).hasMessage("injected");
            assertThat(executor.getQueue()).isEmpty();
            modules.onLeaderElected();
            assertThat(calls.poll(5, TimeUnit.SECONDS)).isNotNull();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(executor.getQueue()).hasSize(1));
            assertThat(calls).isEmpty();
            modules.onLeadershipLost();
            assertThat(executor.getQueue()).isEmpty();
        }
    }
}
