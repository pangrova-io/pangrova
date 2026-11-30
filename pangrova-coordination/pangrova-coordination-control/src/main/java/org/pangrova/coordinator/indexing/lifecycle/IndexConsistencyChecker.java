package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.coordinator.indexing.ddl.IndexSourceAuthority;
import org.pangrova.indexing.build.DataFileInfo;
import org.pangrova.indexing.config.ConsistencyConfig;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.index.SnapshotFileDelta;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Scheduled consistency checker for index coverage.
 *
 * <p>Computes coverage ratio per READY index (indexed files / total data files).
 * When coverage drops below the configured threshold and auto-rebuild is enabled,
 * submits incremental build tasks for uncovered files only.</p>
 *
 * <p>Implements {@link AutoCloseable} to cancel the scheduled task on shutdown.</p>
 */
public final class IndexConsistencyChecker implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(IndexConsistencyChecker.class);

    private final IndexConsistencyContext deps;
    private final IndexLifecycleMetrics lifecycleMetrics;
    private final IndexGenerationRefresher generationRefresher;
    private final IndexGenerationCoverageReader coverageReader;
    private final ScheduledExecutorService scheduler;
    private volatile ScheduledFuture<?> scheduledTask;

    /** Creates the leader-gated index consistency checker. */
    public IndexConsistencyChecker(IndexConsistencyContext deps,
                                   IndexLifecycleMetrics lifecycleMetrics) {
        this.deps = deps;
        this.lifecycleMetrics = lifecycleMetrics;
        this.coverageReader = new IndexGenerationCoverageReader(deps.metadataStore());
        this.generationRefresher = new IndexGenerationRefresher(
                new IndexCommitContext(
                        deps.metadataStore(), deps.buildServices(), deps.accessorResolver()),
                lifecycleMetrics);
        this.scheduler = ManagedExecutorFactory.newSingleThreadScheduledExecutor("index-consistency");
    }

    /**
     * Starts the periodic consistency check at the configured interval.
     */
    public void start() {
        ConsistencyConfig config = deps.config().lifecycle().consistency();
        int intervalMinutes = config.checkIntervalMinutes();
        scheduledTask = scheduler.scheduleAtFixedRate(
                this::runSafe, intervalMinutes, intervalMinutes, TimeUnit.MINUTES);
        LOG.info("action=consistency_checker_started intervalMinutes={} threshold={} autoRebuild={}",
                intervalMinutes, config.rebuildThreshold(), config.autoRebuildEnabled());
    }

    private void runSafe() {
        try {
            checkAll();
        } catch (Exception e) {
            LOG.error("action=consistency_check_failed error={}", e.getMessage(), e);
        }
    }

    /**
     * Runs a single consistency check cycle across all READY and STALE indexes.
     *
     * <p>STALE indexes (parked by {@link StuckBuildRecovery} or data changes) are
     * automatically rebuilt back to READY when auto-rebuild is enabled. This
     * prevents STALE from becoming a terminal state.</p>
     */
    @org.pangrova.common.VisibleForTesting
    void checkAll() {
        MaintenanceLeaderElection leaderElection = deps.leaderElection();
        if (!leaderElection.tryAcquireOrRenew()) {
            LOG.debug("action=consistency_check_skipped reason=not_leader");
            return;
        }

        IndexMetadataStore store = deps.metadataStore();
        ConsistencyConfig config = deps.config().lifecycle().consistency();

        // Phase 1: Check READY indexes for coverage degradation.
        paginateAndCheck(store, IndexState.READY, config);

        // Phase 2: Rebuild STALE indexes back to READY (if auto-rebuild enabled).
        if (config.autoRebuildEnabled()) {
            paginateAndCheck(store, IndexState.STALE, config);
        }
    }

    private void paginateAndCheck(IndexMetadataStore store, IndexState state,
                                  ConsistencyConfig config) {
        // Persist progress only after processing; a crash replays at most one page.
        while (deps.leaderElection().tryAcquireOrRenew()) {
            var page = store.loadMaintenancePage(state, null, 100);
            for (IndexDescriptor descriptor : page.candidates()) {
                reconcileIndex(descriptor, config, state == IndexState.STALE);
            }
            if (!store.completeMaintenancePage(page) || page.exhausted()) return;
        }
    }

    private void reconcileIndex(
            IndexDescriptor descriptor, ConsistencyConfig config, boolean fullReplacement) {
        try {
            SnapshotAwareMetadata snapshotMetadata = IndexSourceAuthority.forDescriptor(
                    deps.metadataStore(), deps.buildServices(), deps.accessorResolver(), descriptor)
                    .resolveSnapshotAwareMetadata(
                            descriptor.catalogName(), descriptor.schemaName(),
                            descriptor.tableName());
            if (snapshotMetadata == null) {
                if (descriptor.state() == IndexState.READY) {
                    markReadyIndexStale(descriptor, "snapshot_metadata_unavailable");
                }
                return;
            }
            reconcileSnapshot(descriptor, config, fullReplacement, snapshotMetadata);
        } catch (Exception e) {
            LOG.error("action=consistency_reconcile_failed indexId={} error={}",
                    descriptor.indexId(), e.getMessage(), e);
        }
    }

    private void reconcileSnapshot(
            IndexDescriptor descriptor,
            ConsistencyConfig config,
            boolean fullReplacement,
            SnapshotAwareMetadata snapshotMetadata) {
        String currentSnapshot = snapshotMetadata.currentSnapshotId().orElse(null);
        if (currentSnapshot == null || currentSnapshot.isBlank()) {
            LOG.debug("action=consistency_skip indexId={} reason=no_current_snapshot",
                    descriptor.indexId());
            return;
        }
        IndexGenerationManifest active = deps.metadataStore()
                .findActiveIndexGeneration(descriptor.indexId()).orElse(null);
        if (active == null && descriptor.state() == IndexState.READY) {
            markReadyIndexStale(descriptor, "missing_active_generation_manifest");
            return;
        }
        var incompatible = active == null ? Optional.<String>empty()
                : IndexGenerationAdmission.incompatibility(descriptor, active);
        if (incompatible.isPresent()) {
            if (!config.autoRebuildEnabled()) {
                markReadyIndexStale(descriptor, incompatible.orElseThrow());
                return;
            }
            fullReplacement = true;
        }
        SnapshotAwareMetadata.SnapshotAdvance advance = null;
        if (!fullReplacement && active != null && !active.sourceSnapshot().isBlank()
                && !active.sourceSnapshot().equals(currentSnapshot)) {
            try {
                advance = snapshotMetadata.observeAdvance(active.sourceSnapshot(), currentSnapshot);
            } catch (SnapshotExpiredException expired) {
                // A retained current snapshot can still be rebuilt when the old lineage has expired.
                LOG.info("action=index_base_snapshot_expired indexId={} snapshot={}",
                        descriptor.indexId(), expired.snapshotId());
            }
        }
        boolean forward = advance != null && advance.relation() == SnapshotRelation.LEFT_ANCESTOR;
        var target = forward ? advance.targetFiles() : snapshotMetadata.listFilesAtSnapshot(currentSnapshot);
        // A failed initial build or a retired generation has no published base.
        // Staging artifacts are not coverage, regardless of the STALE reason.
        var indexed = active == null || (incompatible.isPresent() && descriptor.indexType().requiresNativeArtifact())
                ? Set.<String>of() : coverageReader.read(descriptor, active);
        var coverage = new IndexSnapshotCoverage(target, indexed);
        recordCoverage(descriptor, config, currentSnapshot, coverage);
        boolean currentManifest = active != null && active.sourceSnapshot().equals(currentSnapshot);
        if (!fullReplacement && coverage.exact() && currentManifest) return;
        var delta = forward && coverage.proves(advance.delta()) ? advance.delta() : coverage.replacement();
        refreshSnapshot(descriptor, config, fullReplacement || currentManifest, currentSnapshot, active, delta);
    }

    private void recordCoverage(
            IndexDescriptor descriptor,
            ConsistencyConfig config,
            String currentSnapshot,
            IndexSnapshotCoverage coverage) {
        double ratio = coverage.ratio();
        LOG.info("action=consistency_check indexId={} snapshot={} coverage={} total={} covered={}",
                descriptor.indexId(), currentSnapshot, String.format("%.3f", ratio),
                coverage.total(), coverage.covered());
        if (ratio < config.rebuildThreshold() && lifecycleMetrics != null) {
            lifecycleMetrics.recordLowCoverage(descriptor.indexId(), ratio);
        }
    }

    private void refreshSnapshot(
            IndexDescriptor descriptor, ConsistencyConfig config, boolean forceReplacement,
            String currentSnapshot, IndexGenerationManifest active, SnapshotFileDelta delta) {
        if (!config.autoRebuildEnabled()) {
            if (active != null && !active.sourceSnapshot().equals(currentSnapshot)
                    && descriptor.indexType().requiresNativeArtifact()
                    && deps.metadataStore().retireNativeGenerationForSourceDrift(
                            descriptor, active, currentSnapshot, Instant.now())) {
                LOG.info("action=consistency_native_generation_retired indexId={} generation={}",
                        descriptor.indexId(), active.generation());
                return;
            }
            LOG.warn("action=consistency_refresh_required indexId={} "
                            + "snapshotCurrent={} snapshotIndexed={} autoRebuild=disabled",
                    descriptor.indexId(), currentSnapshot,
                    active == null ? "none" : active.sourceSnapshot());
            return;
        }
        boolean refreshed = generationRefresher.refresh(
                descriptor, new IndexRefreshInput(
                        currentSnapshot,
                        delta.added().stream()
                                .map(IndexConsistencyChecker::toDataFileInfo).toList(),
                        delta.removed(), forceReplacement));
        if (!refreshed) {
            LOG.info("action=consistency_refresh_deferred indexId={} snapshot={}",
                    descriptor.indexId(), currentSnapshot);
            return;
        }
        if (lifecycleMetrics != null) {
            lifecycleMetrics.recordConsistencyRebuild();
        }
    }

    private void markReadyIndexStale(IndexDescriptor descriptor, String reason) {
        boolean updated = deps.metadataStore().updateIndexState(
                descriptor.indexId(), IndexState.STALE.name(), java.time.Instant.now(),
                reason, descriptor.updatedAt(), descriptor.state().name(),
                descriptor.generation());
        LOG.warn("action=index_marked_stale indexId={} reason={} updated={}",
                descriptor.indexId(), reason, updated);
    }

    private static DataFileInfo toDataFileInfo(SnapshotDataFile file) {
        return new DataFileInfo(
                file.path(), file.rowCount(), file.sizeBytes(), file.format());
    }

    @Override
    public void close() {
        if (scheduledTask != null) {
            scheduledTask.cancel(false);
        }
        scheduler.shutdownNow();
        LOG.info("action=consistency_checker_shutdown");
    }
}
