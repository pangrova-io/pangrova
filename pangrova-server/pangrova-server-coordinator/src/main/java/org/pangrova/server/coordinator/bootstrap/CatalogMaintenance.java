package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ExecutorDrain;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.outbox.MetadataSyncService;
import org.pangrova.metadata.outbox.TableVersionObservationReport;
import org.pangrova.metadata.outbox.TableVersionObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** Owns the coordinator's catalog sync and quality discovery schedules across leadership terms. */
final class CatalogMaintenance implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(CatalogMaintenance.class);
    private static final long METADATA_SYNC_INTERVAL_SECONDS = 60;

    // Metadata sync (leader-gated periodic sync for federation catalogs)
    private MetadataSyncService metadataSyncService;
    private TableVersionObserver versionObserver;
    private CatalogRegistry catalogRegistry;
    private final ScheduledExecutorService metadataSyncScheduler;
    private volatile ScheduledFuture<?> metadataSyncTask;
    private volatile Runnable qualityDiscovery;

    CatalogMaintenance() {
        this(ManagedExecutorFactory.newSingleThreadScheduledExecutor("metadata-sync"));
    }

    /** Owns one scheduler across leadership terms and drains it on shutdown. */
    CatalogMaintenance(ScheduledExecutorService scheduler) {
        metadataSyncScheduler = java.util.Objects.requireNonNull(scheduler);
    }

    void setMetadataSyncDeps(MetadataSyncService syncService,
                             CatalogRegistry catalog) {
        this.metadataSyncService = syncService;
        this.catalogRegistry = catalog;
    }

    /** Observes LINKED/MANAGED versions on the same leader-gated cadence as sync. */
    void setVersionObserver(TableVersionObserver observer) {
        this.versionObserver = observer;
    }

    void setQualityDiscovery(Runnable discovery) {
        qualityDiscovery = discovery;
    }

    void start() {
        if (qualityDiscovery == null && (catalogRegistry == null
                || metadataSyncService == null && versionObserver == null)) {
            return;
        }
        metadataSyncTask = metadataSyncScheduler.scheduleWithFixedDelay(
                () -> ExecutorDrain.runOwned(metadataSyncScheduler, this::runMetadataSync),
                catalogRegistry == null ? 0 : METADATA_SYNC_INTERVAL_SECONDS,
                METADATA_SYNC_INTERVAL_SECONDS, TimeUnit.SECONDS);
        LOG.info("event=metadata_sync_started intervalSeconds={}", METADATA_SYNC_INTERVAL_SECONDS);
    }

    void stop() {
        if (metadataSyncTask != null) {
            metadataSyncTask.cancel(false);
            metadataSyncTask = null;
        }
        LOG.info("event=metadata_sync_stopped");
    }

    private void runMetadataSync() {
        if (catalogRegistry == null) {
            discoverQualitySchedules();
            return;
        }
        try {
            CatalogRegistry.DivergenceReport report =
                    catalogRegistry.reconcileFromStore();
            if (!report.isEmpty()) {
                LOG.info("event=periodic_catalog_reconcile loaded={} removed={} loadFailed={}",
                        report.loaded().size(), report.removed().size(), report.loadFailed().size());
            }
        } catch (Exception e) {
            LOG.warn("event=periodic_catalog_reconcile_failed error={}", e.getMessage(), e);
        }

        discoverQualitySchedules();

        if (metadataSyncService != null) {
            try {
                syncCatalogs();
            } catch (RuntimeException failure) {
                LOG.warn("event=metadata_sync_catalog_listing_failed", failure);
            }
        }
        if (versionObserver != null) {
            try {
                observeTableVersions();
            } catch (RuntimeException failure) {
                LOG.warn("event=table_version_observation_failed", failure);
            }
        }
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

    private void syncCatalogs() {
        for (String catalogName : catalogRegistry.listCatalogNames()) {
            try {
                CatalogHandle handle = catalogRegistry.getCatalog(catalogName);
                handle.federationSource().ifPresent(source ->
                        metadataSyncService.syncWithRetry(handle.getDescriptor(), source));
            } catch (Exception e) {
                LOG.warn("event=metadata_sync_catalog_failed catalog={} error={}",
                        catalogName, e.getMessage(), e);
            }
        }
    }

    private void observeTableVersions() {
        for (TableVersionObservationReport report
                : versionObserver.observeAll()) {
            if (report.versionChanges() > 0 || report.identityChanges() > 0
                    || report.missing() > 0 || report.hasFailures()) {
                LOG.info("event=table_version_observed catalog={} checked={} "
                                + "versionChanges={} identityChanges={} missing={} "
                                + "unsupported={} errors={}",
                        report.catalogName(), report.checked(), report.versionChanges(),
                        report.identityChanges(), report.missing(), report.unsupported(),
                        report.errors().size());
            }
        }
    }

    @Override
    public void close() {
        stop();
        shutdown(metadataSyncScheduler);
    }

    private static void shutdown(ScheduledExecutorService scheduler) {
        scheduler.shutdownNow();
        ExecutorDrain.shutdownAndAwait(scheduler, CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS);
    }
}
