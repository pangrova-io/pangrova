package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ExecutorDrain;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** Runs quality discovery for the current maintenance term. */
final class CatalogMaintenance implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(CatalogMaintenance.class);
    private static final long DISCOVERY_INTERVAL_SECONDS = 60;

    private final ScheduledExecutorService scheduler;
    private volatile ScheduledFuture<?> discoveryTask;
    private volatile Runnable qualityDiscovery;

    CatalogMaintenance() {
        this(ManagedExecutorFactory.newSingleThreadScheduledExecutor("quality-discovery"));
    }

    /** Owns one scheduler across leadership terms and drains it on shutdown. */
    CatalogMaintenance(ScheduledExecutorService scheduler) {
        this.scheduler = java.util.Objects.requireNonNull(scheduler);
    }

    void setQualityDiscovery(Runnable discovery) {
        qualityDiscovery = discovery;
    }

    void start() {
        if (qualityDiscovery == null || discoveryTask != null) return;
        discoveryTask = scheduler.scheduleWithFixedDelay(
                () -> ExecutorDrain.runOwned(scheduler, this::discoverQualitySchedules),
                0,
                DISCOVERY_INTERVAL_SECONDS, TimeUnit.SECONDS);
        LOG.info("event=quality_discovery_started intervalSeconds={}", DISCOVERY_INTERVAL_SECONDS);
    }

    void stop() {
        if (discoveryTask != null) {
            discoveryTask.cancel(false);
            discoveryTask = null;
        }
        LOG.info("event=quality_discovery_stopped");
    }

    private void discoverQualitySchedules() {
        var discovery = qualityDiscovery;
        if (discovery != null) {
            try {
                discovery.run();
            } catch (RuntimeException failure) {
                LOG.warn("event=quality_schedule_discovery_failed", failure);
            }
        }
    }

    @Override
    public void close() {
        stop();
        shutdown(scheduler);
    }

    private static void shutdown(ScheduledExecutorService scheduler) {
        scheduler.shutdownNow();
        ExecutorDrain.shutdownAndAwait(scheduler, CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS);
    }
}
