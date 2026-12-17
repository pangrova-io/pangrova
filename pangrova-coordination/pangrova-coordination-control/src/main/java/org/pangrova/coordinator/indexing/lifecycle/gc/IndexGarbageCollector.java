package org.pangrova.coordinator.indexing.lifecycle.gc;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.coordinator.indexing.lifecycle.IndexLifecycleMetrics;
import org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection;
import org.pangrova.coordinator.maintenance.contract.ExactGcContext;
import org.pangrova.coordinator.maintenance.IndexGcExecutor;
import org.pangrova.coordinator.maintenance.UnifiedGcCoordinator;
import org.pangrova.coordinator.maintenance.UnifiedGcCoordinator.ScheduledFence;
import org.pangrova.coordinator.maintenance.enums.GcDomain;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.MappedArtifactRetirement;
import org.pangrova.persistence.indexing.api.enums.MappingRetirementState;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntent;
import org.pangrova.indexing.storage.IndexStorageLayout;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.stream.Collectors;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.pangrova.coordinator.indexing.lifecycle.gc.enums.PurgeState;

/**
 * Scheduled garbage collector for index files and metadata.
 *
 * <p>Phase 1 — Orphan cleanup: for each READY index, compares indexed
 * files against current data files to find and remove orphans.
 * Phase 2 — DROPPED purge: permanently deletes indexes past the
 * grace period.</p>
 *
 * <p>Implements {@link AutoCloseable} to cancel the scheduled task
 * on shutdown.</p>
 */
public final class IndexGarbageCollector implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(IndexGarbageCollector.class);
    private static final int SCALAR_ORPHAN_BATCH_SIZE = 256;
    private static final int MAPPED_RETIREMENT_BATCH_SIZE = 256;
    static final int MAPPING_PAGE_SIZE = 1024;
    static final int MAX_MAPPING_PAGES_PER_RUN = 16;
    private static final int DROPPED_PAGE_SIZE = 100;
    static final int DROPPED_MAPPING_PAGE_SIZE = 256;
    static final int MAX_DROPPED_PAGES_PER_RUN = 16;

    private final IndexGcContext deps;
    private final IndexLifecycleMetrics lifecycleMetrics;
    private final MaintenanceLeaderElection leaderElection;
    private final ScheduledExecutorService scheduler;
    private final IndexGcExecutor coordinated;
    private volatile ScheduledFuture<?> scheduledTask;
    private volatile NativeIndexRetirementSweep nativeRetirement;

    /** Trusted host enrollment only; the regular collector never infers a retirement role. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void installNativeRetirement(NativeIndexRetirementSweep.OriginalRetirementRoute route) {
        if (nativeRetirement != null) throw new IllegalStateException("Native index retirement already installed");
        nativeRetirement = new NativeIndexRetirementSweep(deps.metadataStore(), route);
    }

    /** Creates a collector without a leader election gate. */
    public IndexGarbageCollector(IndexGcContext deps, IndexLifecycleMetrics lifecycleMetrics) {
        this(deps, lifecycleMetrics, null);
    }

    /** Creates a collector that runs only while holding the maintenance lease. */
    public IndexGarbageCollector(IndexGcContext deps, IndexLifecycleMetrics lifecycleMetrics,
                                 MaintenanceLeaderElection leaderElection) {
        this.deps = deps;
        this.lifecycleMetrics = lifecycleMetrics;
        this.leaderElection = leaderElection;
        this.coordinated = new IndexGcExecutor(context -> {
            var result = runCoordinatedGc(context);
            return new org.pangrova.coordinator.maintenance.PhysicalGcExecutor.Result(
                    result.orphanedCount(), result.purgedCount(), result.dropped().failedCount());
        }, Duration.ofMinutes(deps.config().gcGracePeriodMinutes()));
        this.scheduler = ManagedExecutorFactory.newSingleThreadScheduledExecutor("index-gc");
    }

    /**
     * Starts the periodic GC task at the configured interval.
     */
    public void start() {
        int intervalMinutes = deps.config().gcIntervalMinutes();
        scheduledTask = scheduler.scheduleAtFixedRate(
                this::runSafe, intervalMinutes, intervalMinutes, TimeUnit.MINUTES);
        LOG.info("action=gc_started intervalMinutes={}", intervalMinutes);
    }

    /**
     * Cancels the periodic GC task. Called when this node loses maintenance leadership.
     * The scheduler thread pool remains alive for re-election.
     * Idempotent — safe to call multiple times.
     */
    public void stopSchedule() {
        if (scheduledTask != null) {
            scheduledTask.cancel(false);
            scheduledTask = null;
        }
        LOG.info("action=gc_schedule_stopped");
    }

    /**
     * Re-starts the periodic GC task. Called when this node becomes maintenance leader.
     * Idempotent — cancels any existing schedule before starting a new one.
     */
    public void startSchedule() {
        stopSchedule();
        int intervalMinutes = deps.config().gcIntervalMinutes();
        scheduledTask = scheduler.scheduleAtFixedRate(
                this::runSafe, intervalMinutes, intervalMinutes, TimeUnit.MINUTES);
        LOG.info("action=gc_schedule_started intervalMinutes={}", intervalMinutes);
    }

    @org.pangrova.common.VisibleForTesting
    void runSafe() {
        try {
            if (leaderElection == null) {
                observe(runGc());
                return;
            }
            leaderElection.acquireOrRenewEpoch().ifPresent(epoch ->
                    UnifiedGcCoordinator.runScheduledDomain(coordinated, java.time.Clock.systemUTC(),
                            new ScheduledFence(GcDomain.INDEX, epoch, leaderElection::holdsEpoch)));
        } catch (Exception e) {
            LOG.error("action=gc_failed error={}", e.getMessage(), e);
        }
    }

    private void observe(GcResult result) {
        if (!result.started()) return;
        if (lifecycleMetrics != null) {
            lifecycleMetrics.recordGcCycle(result.orphanedCount(),
                    result.artifactsReclaimed(), result.purgedCount());
            lifecycleMetrics.recordGcSweep(result.mappingPagesVisited(),
                    result.mappingRowsVisited(), result.droppedPagesVisited());
            lifecycleMetrics.recordDroppedRetirement(result.dropped().mappingsRetired(),
                    result.dropped().deferredCount(), result.dropped().failedCount());
        }
        LOG.info("action=gc_completed retiredMappings={} scalarReclaimed={} mappedReclaimed={} "
                        + "purgedIndexes={} mappingPagesVisited={} mappingRowsVisited={} droppedPagesVisited={} "
                        + "droppedMappingsRetired={} droppedDeferred={} droppedFailed={}",
                result.orphanedCount(), result.scalarArtifactsReclaimed(), result.mappedArtifactsReclaimed(),
                result.purgedCount(), result.mappingPagesVisited(), result.mappingRowsVisited(),
                result.droppedPagesVisited(), result.dropped().mappingsRetired(),
                result.dropped().deferredCount(), result.dropped().failedCount());
    }

    /** The production scheduler supplies the same exact index epoch for the whole pass. */
    public GcResult runCoordinatedGc(ExactGcContext context) {
        if (leaderElection == null || context.leaderEpoch().isEmpty()) return GcResult.SKIPPED;
        long epoch = context.leaderEpoch().getAsLong();
        context.requireCurrent().run();
        Runnable requireCurrent = () -> {
            context.requireCurrent().run();
            if (!leaderElection.holdsEpoch(epoch)) throw new CancellationException("Original index GC epoch retired");
        };
        var retirement = nativeRetirement;
        if (retirement != null) {
            retirement.run(context.cutoff(), requireCurrent);
        }
        var result = collect(requireCurrent, () -> {
            if (!leaderElection.renewHeldEpoch(epoch)) {
                throw new CancellationException("Original index GC epoch could not be renewed");
            }
            return true;
        });
        observe(result);
        return result;
    }

    /**
     * Executes a single GC cycle.
     *
     * @return the GC result with counts
     */
    @org.pangrova.common.VisibleForTesting
    public GcResult runGc() {
        // Leader gate: only the maintenance leader runs GC (Req 4.AC2)
        if (leaderElection != null && !leaderElection.tryAcquireOrRenew()) {
            LOG.debug("action=gc_skipped reason=not_leader");
            return GcResult.SKIPPED;
        }
        return collect(() -> {}, () -> leaderElection == null || leaderElection.tryAcquireOrRenew());
    }

    private GcResult collect(Runnable requireCurrent, BooleanSupplier renew) {
        requireCurrent.run();
        int scalarArtifactsReclaimed = cleanScalarArtifacts(requireCurrent);
        MappingProgress mapping = cleanOrphans(requireCurrent, renew);
        int mappedArtifactsReclaimed = cleanMappedArtifacts(requireCurrent);
        var purge = purgeDropped(requireCurrent, renew);
        requireCurrent.run();
        return new GcResult(true, mapping.removed(), scalarArtifactsReclaimed, mappedArtifactsReclaimed,
                mapping.pagesVisited(), mapping.rowsVisited(), purge);
    }

    /** Reclaims only exact, drained pre-mapping scalar writes, never expired writer heartbeats alone. */
    private int cleanScalarArtifacts(Runnable requireCurrent) {
        IndexMetadataStore store = deps.metadataStore();
        Instant cutoff = Instant.ofEpochMilli(System.currentTimeMillis()
                - TimeUnit.MINUTES.toMillis(deps.config().gcGracePeriodMinutes()));
        int removed = 0;
        for (var intent : store.pollScalarArtifactReclaimCandidates(cutoff, SCALAR_ORPHAN_BATCH_SIZE)) {
            try {
                boolean[] reclaimed = {false};
                store.withIndexLifecycleLock(intent.indexId(), () -> {
                    requireCurrent.run();
                    reclaimed[0] = reclaimScalarArtifact(store, intent, requireCurrent);
                });
                if (reclaimed[0]) removed++;
            } catch (CancellationException lostLease) {
                throw lostLease;
            } catch (RuntimeException failure) {
                LOG.warn("action=scalar_orphan_reclaim_deferred indexId={}", intent.indexId(), failure);
            }
        }
        return removed;
    }

    private boolean reclaimScalarArtifact(IndexMetadataStore store, ScalarArtifactIntent intent,
            Runnable requireCurrent) {
        var descriptor = store.findIndex(intent.indexId()).orElse(null);
        if (descriptor == null || !isCanonicalScalarArtifact(descriptor, intent)
                || !store.beginScalarArtifactReclaim(intent)) {
            return false;
        }
        if (!deleteIndexFile(intent.artifactPath(), descriptor, requireCurrent)) {
            return false; // Durable DELETE_PENDING is retried, including an uncertain deletion.
        }
        store.completeScalarArtifactReclaim(intent);
        return true;
    }

    private boolean isCanonicalScalarArtifact(IndexDescriptor descriptor, ScalarArtifactIntent intent) {
        String expected = new IndexStorageLayout(deps.config().baseIndexPath()).indexFilePath(
                descriptor.withGeneration(intent.generation(), descriptor.updatedAt()),
                java.util.UUID.fromString(intent.attemptOwner()), intent.dataFilePath());
        if (!expected.equals(intent.artifactPath())) {
            LOG.warn("action=scalar_orphan_path_mismatch indexId={}", descriptor.indexId());
            return false;
        }
        return true;
    }

    private record MappingProgress(int removed, int pagesVisited, int rowsVisited) {}

    private MappingProgress cleanOrphans(Runnable requireCurrent, BooleanSupplier renew) {
        IndexMetadataStore store = deps.metadataStore();
        long graceMillis = TimeUnit.MINUTES.toMillis(deps.config().gcGracePeriodMinutes());
        Instant createdBefore = Instant.ofEpochMilli(System.currentTimeMillis() - graceMillis);
        int removed = 0;
        int pagesVisited = 0;
        int rowsVisited = 0;
        while (pagesVisited < MAX_MAPPING_PAGES_PER_RUN
                && renew.getAsBoolean()) {
            requireCurrent.run();
            var page = store.loadStaleMappingPage(graceMillis, createdBefore, MAPPING_PAGE_SIZE);
            pagesVisited++;
            rowsVisited += page.visitedCount();
            var descriptorMap = fetchDescriptors(store, page.candidates());
            removed += processOrphanMappings(store, page.candidates(), descriptorMap, requireCurrent);
            requireCurrent.run();
            if (!store.completeStaleMappingPage(page) || page.exhausted()) break;
        }
        return new MappingProgress(removed, pagesVisited, rowsVisited);
    }

    private static Map<String, IndexDescriptor> fetchDescriptors(IndexMetadataStore store,
                                                                  List<IndexFileMapping> mappings) {
        List<String> indexIds = mappings.stream()
                .map(IndexFileMapping::indexId)
                .distinct()
                .toList();
        return indexIds.isEmpty() ? Map.of() : store.findIndexesByIds(indexIds);
    }

    private int processOrphanMappings(IndexMetadataStore store, List<IndexFileMapping> staleMappings,
                                      Map<String, IndexDescriptor> descriptorMap, Runnable requireCurrent) {
        var candidatesByIndex = staleMappings.stream()
                .filter(mapping -> !shouldSkipMapping(mapping, descriptorMap.get(mapping.indexId())))
                .collect(Collectors.groupingBy(IndexFileMapping::indexId));
        int removed = 0;
        for (var entry : candidatesByIndex.entrySet()) {
            requireCurrent.run();
            var descriptor = descriptorMap.get(entry.getKey());
            var result = store.removeOrphanMappings(descriptor.indexId(), descriptor.state(),
                    descriptor.generation(), entry.getValue());
            // The transaction durably schedules unreferenced paths; never delete its ephemeral return value.
            removed += result.mappingsRemoved();
        }
        return removed;
    }

    private int cleanMappedArtifacts(Runnable requireCurrent) {
        IndexMetadataStore store = deps.metadataStore();
        int removed = 0;
        for (var retirement : store.pollMappedArtifactRetirements(MAPPED_RETIREMENT_BATCH_SIZE)) {
            try {
                boolean[] reclaimed = {false};
                store.withIndexLifecycleLock(retirement.indexId(),
                        () -> {
                            requireCurrent.run();
                            reclaimed[0] = reclaimMappedArtifact(store, retirement, requireCurrent);
                        });
                if (reclaimed[0]) removed++;
            } catch (CancellationException lostLease) {
                throw lostLease;
            } catch (RuntimeException failure) {
                LOG.warn("action=mapped_artifact_reclaim_deferred retirementId={}", retirement.retirementId(), failure);
            }
        }
        return removed;
    }

    private boolean reclaimMappedArtifact(IndexMetadataStore store, MappedArtifactRetirement retirement,
            Runnable requireCurrent) {
        IndexDescriptor descriptor = store.findIndex(retirement.indexId()).orElse(null);
        if (descriptor == null || !new IndexStorageLayout(deps.config().baseIndexPath()).isRetiredIndexFilePath(
                descriptor, retirement.dataFilePath(), retirement.retiredGeneration(), retirement.artifactPath())) {
            LOG.warn("action=mapped_artifact_path_unproven retirementId={}", retirement.retirementId());
            return false;
        }
        if (store.beginMappedArtifactReclaim(retirement)
                && deleteIndexFile(retirement.artifactPath(), descriptor, requireCurrent)) {
            store.completeMappedArtifactReclaim(retirement);
            return true;
        }
        return false;
    }

    private boolean shouldSkipMapping(IndexFileMapping mapping, IndexDescriptor descriptor) {
        if (descriptor == null) {
            return true;
        }
        if (descriptor.state() == IndexState.BUILDING) {
            LOG.warn("action=gc_skip_building indexId={} file={}", mapping.indexId(), mapping.dataFilePath());
            return true;
        }
        if (mapping.generation() >= descriptor.generation() - 1) {
            LOG.debug("action=gc_skip_generation_fence indexId={} file={} mappingGen={} currentGen={}",
                    mapping.indexId(), mapping.dataFilePath(), mapping.generation(), descriptor.generation());
            return true;
        }
        return false;
    }

    private record PurgeAttempt(PurgeState state, int mappingsRetired) {}

    private GcResult.DroppedProgress purgeDropped(Runnable requireCurrent, BooleanSupplier renew) {
        IndexMetadataStore store = deps.metadataStore();
        long gracePeriodMs = TimeUnit.MINUTES.toMillis(deps.config().gcGracePeriodMinutes());
        Instant cutoff = Instant.ofEpochMilli(System.currentTimeMillis() - gracePeriodMs);
        int purgedCount = 0;
        int deferredCount = 0;
        int failedCount = 0;
        int mappingsRetired = 0;
        int pagesVisited = 0;

        // Preserve the durable descriptor cursor after each page. Each candidate
        // gets at most one bounded mapping retirement page per invocation.
        while (pagesVisited < MAX_DROPPED_PAGES_PER_RUN
                && renew.getAsBoolean()) {
            requireCurrent.run();
            var page = store.loadMaintenancePage(IndexState.DROPPED, cutoff, DROPPED_PAGE_SIZE);
            pagesVisited++;
            for (IndexDescriptor descriptor : page.candidates()) {
                PurgeAttempt attempt = purgeDroppedIndex(store, descriptor, cutoff, requireCurrent);
                mappingsRetired += attempt.mappingsRetired();
                if (attempt.state() == PurgeState.PURGED) purgedCount++;
                if (attempt.state() == PurgeState.DEFERRED) deferredCount++;
                if (attempt.state() == PurgeState.FAILED) failedCount++;
            }
            requireCurrent.run();
            if (!store.completeMaintenancePage(page) || page.exhausted()) break;
        }
        return new GcResult.DroppedProgress(purgedCount, pagesVisited, mappingsRetired, deferredCount, failedCount);
    }

    private PurgeAttempt purgeDroppedIndex(IndexMetadataStore store, IndexDescriptor descriptor, Instant cutoff,
            Runnable requireCurrent) {
        try {
            PurgeAttempt[] attempt = {new PurgeAttempt(PurgeState.SKIPPED, 0)};
            store.withIndexLifecycleLock(descriptor.indexId(), () -> {
                IndexDescriptor current = store.findIndex(descriptor.indexId()).orElse(null);
                if (current != null && current.state() == IndexState.DROPPED
                        && current.updatedAt() != null && current.updatedAt().isBefore(cutoff)) {
                    requireCurrent.run();
                    attempt[0] = purgeIndex(current, requireCurrent);
                }
            });
            return attempt[0];
        } catch (CancellationException lostLease) {
            throw lostLease;
        } catch (RuntimeException failure) {
            LOG.error("action=index_purge_failed indexId={} error={}",
                    descriptor.indexId(), failure.getMessage(), failure);
            return new PurgeAttempt(PurgeState.FAILED, 0);
        }
    }

    private PurgeAttempt purgeIndex(IndexDescriptor descriptor, Runnable requireCurrent) {
        IndexMetadataStore store = deps.metadataStore();
        String indexId = descriptor.indexId();
        if (store.hasScalarArtifactIntents(indexId) || store.hasPendingMappedArtifactRetirements(indexId)
                || store.hasPendingNativeGenerationRetirement(indexId)) {
            return new PurgeAttempt(PurgeState.DEFERRED, 0);
        }
        // Native publication receipts must be discharged before the original
        // snapshot can be unpinned. Descriptor-only fencing is too late.
        // Keep the descriptor for a later retry if snapshot release fails.
        unpinSnapshot(descriptor, requireCurrent);
        requireCurrent.run();
        var retirement = store.retireDroppedIndexMappingPage(indexId, descriptor.updatedAt(),
                descriptor.generation(), DROPPED_MAPPING_PAGE_SIZE);
        int retired = retirement.retiredCount();
        if (retirement.state() != MappingRetirementState.DRAINED) {
            return new PurgeAttempt(PurgeState.DEFERRED, retired);
        }
        try {
            if (store.hasPendingMappedArtifactRetirements(indexId)) {
                return new PurgeAttempt(PurgeState.DEFERRED, retired);
            }
            requireCurrent.run();
            store.purgeIndex(indexId);
            LOG.info("action=index_purged indexId={} indexName={}", indexId, descriptor.indexName());
            return new PurgeAttempt(PurgeState.PURGED, retired);
        } catch (CancellationException lostLease) {
            throw lostLease;
        } catch (RuntimeException failure) {
            LOG.error("action=index_purge_failed indexId={} error={}", indexId, failure.getMessage(), failure);
            return new PurgeAttempt(PurgeState.FAILED, retired);
        }
    }

    /**
     * Unpins the snapshot previously pinned by this index, allowing compaction
     * to reclaim it if no other pins remain.
     */
    private void unpinSnapshot(IndexDescriptor descriptor, Runnable requireCurrent) {
        SnapshotPinProvider pinProvider = deps.snapshotPinProvider();
        if (pinProvider == null) {
            if (descriptor.buildSnapshotId() != null && !descriptor.buildSnapshotId().isEmpty()
                    || descriptor.lastIndexedSnapshotId() != null
                    && !descriptor.lastIndexedSnapshotId().isEmpty()) {
                throw new IllegalStateException("Snapshot pin provider is required to purge index "
                        + descriptor.indexId());
            }
            return;
        }
        List<org.pangrova.connector.api.index.SnapshotPinReference> snapshots = pinProvider.getSnapshotPinsForIndex(
                descriptor.catalogName(), descriptor.schemaName(),
                descriptor.tableName(), descriptor.indexId());
        for (var snapshot : snapshots) {
            requireCurrent.run();
            pinProvider.unpinSnapshot(
                    descriptor.catalogName(), descriptor.schemaName(),
                    descriptor.tableName(), snapshot.snapshotToken(), snapshot.owner());
            LOG.info("action=snapshot_unpinned indexId={} snapshotId={} owner={}",
                    descriptor.indexId(), snapshot.snapshotToken(), snapshot.owner().id());
        }
    }

    private boolean deleteIndexFile(String indexFilePath, IndexDescriptor descriptor, Runnable requireCurrent) {
        try {
            FileSystemAccessor fsAccessor = deps.fileAccessor().apply(descriptor);
            if (fsAccessor.exists(indexFilePath)) {
                requireCurrent.run();
                fsAccessor.deleteFile(indexFilePath);
            }
            return true;
        } catch (CancellationException lostLease) {
            throw lostLease;
        } catch (Exception e) {
            LOG.warn("action=gc_delete_failed indexId={} file={} error={}",
                    descriptor.indexId(), indexFilePath, e.getMessage());
            return false;
        }
    }

    @Override
    public void close() {
        if (scheduledTask != null) {
            scheduledTask.cancel(false);
        }
        scheduler.shutdownNow();
        LOG.info("action=gc_shutdown");
    }
}
