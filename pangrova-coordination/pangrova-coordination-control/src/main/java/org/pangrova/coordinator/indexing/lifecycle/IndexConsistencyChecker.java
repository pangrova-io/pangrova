package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.coordinator.indexing.ddl.IndexSourceAuthority;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.connector.IndexSourceSelection;
import org.pangrova.indexing.build.DataFileInfo;
import org.pangrova.indexing.config.ConsistencyConfig;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.ScalarGenerationCoverage;
import org.pangrova.persistence.indexing.api.metadata.NativeIndexCoverageInvalidException;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.index.SnapshotFileDelta;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.indexing.api.evolution.IndexSchemaRebuildPolicy;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Scheduled consistency checker for index coverage.
 *
 * <p>Observes complete selected source coverage. A proven incomplete current
 * scalar generation is isolated; automatic maintenance rebuilds or incrementally
 * replaces generations only under the existing selected-source fences.</p>
 *
 * <p>Implements {@link AutoCloseable} to cancel the scheduled task on shutdown.</p>
 */
public final class IndexConsistencyChecker implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(IndexConsistencyChecker.class);
    static final String CURRENT_COVERAGE_MISMATCH = "index_generation_coverage_mismatch";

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
     * automatically rebuilt back to READY when auto-rebuild is enabled and the
     * descriptor does not require an explicit schema rebuild.</p>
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
                reconcileIndex(descriptor, config, state == IndexState.STALE
                        && !ScalarGenerationRefreshPlan.destructiveReuseCandidate(descriptor));
            }
            if (!store.completeMaintenancePage(page) || page.exhausted()) return;
        }
    }

    private void reconcileIndex(
            IndexDescriptor descriptor, ConsistencyConfig config, boolean fullReplacement) {
        if (IndexSchemaRebuildPolicy.requiresExplicitRebuild(descriptor)) {
            return;
        }
        try {
            var accessors = IndexSourceAuthority.forDescriptor(
                    deps.metadataStore(), deps.buildServices(), deps.accessorResolver(), descriptor);
            SnapshotAwareMetadata snapshotMetadata = accessors.resolveSnapshotAwareMetadata(
                            descriptor.catalogName(), descriptor.schemaName(),
                            descriptor.tableName());
            if (snapshotMetadata == null) {
                if (descriptor.state() == IndexState.READY) {
                    markIndexStale(descriptor, "snapshot_metadata_unavailable");
                }
                return;
            }
            reconcileSnapshot(descriptor, config, fullReplacement, snapshotMetadata, accessors);
        } catch (Exception e) {
            LOG.error("action=consistency_reconcile_failed indexId={} error={}",
                    descriptor.indexId(), e.getMessage(), e);
        }
    }

    private void reconcileSnapshot(
            IndexDescriptor descriptor,
            ConsistencyConfig config,
            boolean fullReplacement,
            SnapshotAwareMetadata snapshotMetadata,
            ConnectorAccessorResolver accessors) {
        String currentSnapshot = snapshotMetadata.currentSnapshotId().orElse(null);
        IndexGenerationManifest active = deps.metadataStore()
                .findActiveIndexGeneration(descriptor.indexId()).orElse(null);
        if (missingScalarPublication(descriptor, active)) {
            markIndexStale(descriptor, "missing_active_generation_manifest");
            return;
        }
        if (currentSnapshot == null || currentSnapshot.isBlank()) {
            reconcileCurrentEmpty(descriptor, config, fullReplacement, active, accessors, snapshotMetadata);
            return;
        }
        if (!admitScalarSource(descriptor, active, accessors)) return;
        fullReplacement = requiresCompleteReplacement(descriptor, fullReplacement, currentSnapshot, accessors);
        if (active == null && descriptor.state() == IndexState.READY) {
            markIndexStale(descriptor, "missing_active_generation_manifest");
            return;
        }
        if (NativeSourceTransition.isEmptyBase(descriptor, active)) {
            reconcileNativeFirstSnapshot(descriptor, config, currentSnapshot, active, accessors, snapshotMetadata);
            return;
        }
        if (isCurrentNative(descriptor, active, currentSnapshot)) {
            reconcileCurrentNative(descriptor, config, fullReplacement,
                    currentSnapshot, active, accessors, snapshotMetadata);
            return;
        }
        if (!admitForwardNativeSource(descriptor, active, currentSnapshot, accessors)) {
            return;
        }
        if (reconcileCurrentScalarCoverage(descriptor, config, fullReplacement, currentSnapshot,
                active, accessors, snapshotMetadata)) {
            return;
        }
        var incompatible = incompatibility(descriptor, active, fullReplacement, accessors, snapshotMetadata);
        if (incompatible.isPresent()) {
            if (!config.autoRebuildEnabled()) {
                markIndexStale(descriptor, incompatible.orElseThrow());
                return;
            }
            fullReplacement = true;
        }
        var advance = observeAdvance(descriptor, active, fullReplacement, currentSnapshot, snapshotMetadata);
        reconcileObservedCoverage(descriptor, config, fullReplacement, currentSnapshot,
                active, advance, snapshotMetadata);
    }

    private boolean admitForwardNativeSource(IndexDescriptor descriptor, IndexGenerationManifest active,
            String snapshot, ConnectorAccessorResolver accessors) {
        return !descriptor.indexType().requiresNativeArtifact()
                || (active == null && descriptor.lastIndexedSnapshotId() == null)
                || admitNativeSourceTransition(descriptor, active, snapshot, accessors);
    }

    private boolean admitNativeSourceTransition(IndexDescriptor descriptor, IndexGenerationManifest active,
            String snapshot, ConnectorAccessorResolver accessors) {
        var observed = NativeSourceTransition.observe(
                deps.metadataStore(), deps.buildServices(), descriptor, active, accessors, snapshot);
        if (observed == NativeSourceTransition.Observation.UNQUALIFIED) {
            markIndexStale(descriptor, IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
        }
        return observed == NativeSourceTransition.Observation.QUALIFIED;
    }

    private void reconcileNativeFirstSnapshot(IndexDescriptor descriptor, ConsistencyConfig config,
            String snapshot, IndexGenerationManifest active, ConnectorAccessorResolver accessors,
            SnapshotAwareMetadata snapshotMetadata) {
        if (!config.autoRebuildEnabled()) {
            var observation = NativeSourceTransition.observe(deps.metadataStore(), deps.buildServices(),
                    descriptor, active, accessors, snapshot);
            if (observation != NativeSourceTransition.Observation.UNAVAILABLE) {
                markIndexStale(descriptor, observation == NativeSourceTransition.Observation.QUALIFIED
                        ? "source_empty_to_snapshot" : IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
            }
            return; // Never retire a retained logical empty publication merely because data arrived.
        }
        var target = snapshotMetadata.listFilesAtSnapshot(snapshot).stream()
                .map(IndexConsistencyChecker::toDataFileInfo).toList();
        if (generationRefresher.refresh(descriptor, new IndexRefreshInput(snapshot, target, List.of(), true))
                && lifecycleMetrics != null) {
            lifecycleMetrics.recordConsistencyRebuild();
        }
    }

    private static boolean isCurrentNative(IndexDescriptor descriptor,
            IndexGenerationManifest active, String snapshot) {
        return active != null && descriptor.indexType().requiresNativeArtifact()
                && active.sourceSnapshot().equals(snapshot);
    }

    private void reconcileCurrentEmpty(IndexDescriptor descriptor, ConsistencyConfig config,
            boolean fullReplacement, IndexGenerationManifest active, ConnectorAccessorResolver accessors,
            SnapshotAwareMetadata snapshotMetadata) {
        if (descriptor.indexType().requiresNativeArtifact()) {
            if (active != null && !NativeSourceTransition.isEmptyBase(descriptor, active)) {
                if (admitNativeSourceTransition(
                        descriptor, active, SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT, accessors)) {
                    // Even a known owner with no current physical snapshot is
                    // not a nonempty current coverage proof.
                    markIndexStale(descriptor, "source_snapshot_unavailable");
                }
                return;
            }
            reconcileCurrentNative(descriptor, config, fullReplacement,
                    SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT, active, accessors, snapshotMetadata);
        } else if (admitScalarSource(descriptor, active, accessors)) {
            reconcileEmpty(descriptor, config, active, accessors);
        }
    }

    private static boolean missingScalarPublication(IndexDescriptor descriptor, IndexGenerationManifest active) {
        return !descriptor.indexType().requiresNativeArtifact() && active == null
                && descriptor.state() == IndexState.READY;
    }

    private boolean admitScalarSource(IndexDescriptor descriptor, IndexGenerationManifest active,
            ConnectorAccessorResolver accessors) {
        if (descriptor.indexType().requiresNativeArtifact()
                || (active == null && descriptor.lastIndexedSnapshotId() == null)) {
            return true;
        }
        var observed = ScalarPublicationSource.observeCurrent(
                deps.metadataStore(), descriptor, active, accessors);
        if (observed == ScalarPublicationSource.Observation.UNQUALIFIED) {
            markIndexStale(descriptor, IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
        }
        return observed == ScalarPublicationSource.Observation.QUALIFIED;
    }

    /** No snapshot ID is not sufficient evidence that an index has zero physical members. */
    private void reconcileEmpty(IndexDescriptor descriptor, ConsistencyConfig config,
            IndexGenerationManifest active, ConnectorAccessorResolver accessors) {
        var selected = ScalarPublicationSource.current(descriptor, accessors).orElse(null);
        if (selected != null && selected.state() == ReadSnapshotState.SNAPSHOT) {
            return; // The source advanced after currentSnapshotId was observed.
        }
        if (selected == null || !ScalarPublicationSource.matchesEmptyBase(descriptor, active, accessors, selected)
                || !accessors.findSelectedScalarFiles(descriptor.catalogName(), selected)
                        .filter(List::isEmpty).isPresent()) {
            markIndexStale(descriptor, IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
            return;
        }
        if (!ScalarPublicationSource.current(descriptor, accessors)
                .filter(current -> IndexSourceSelection.sameSelection(selected, current)).isPresent()) {
            return; // The exact empty observation changed while validating its inventory.
        }
        var complete = completeScalarCoverage(descriptor, config, "", active, List.of());
        if (complete.isEmpty()) return;
        if (descriptor.state() == IndexState.READY) {
            if (!complete.orElseThrow()) markIndexStale(descriptor, CURRENT_COVERAGE_MISMATCH);
            return;
        }
        if (config.autoRebuildEnabled()
                && generationRefresher.refresh(descriptor, IndexRefreshInput.emptyReplacement(selected))
                && lifecycleMetrics != null) {
            lifecycleMetrics.recordConsistencyRebuild();
        }
    }

    /**
     * Reconciles the current Native publication only after exact selected
     * incarnation and schema evidence. Missing provider evidence is not zero
     * coverage; a known unqualified publication needs an explicit rebuild.
     */
    private void reconcileCurrentNative(IndexDescriptor descriptor, ConsistencyConfig config,
            boolean fullReplacement, String snapshot, IndexGenerationManifest active,
            ConnectorAccessorResolver accessors, SnapshotAwareMetadata snapshotMetadata) {
        var selected = qualifiedNativeSelection(descriptor, snapshot, active, accessors).orElse(null);
        if (selected == null) return;
        var incompatible = IndexGenerationAdmission.incompatibility(descriptor, active);
        if (incompatible.isPresent() && !config.autoRebuildEnabled()) {
            if (nativeObservationCurrent(descriptor, snapshot, active, accessors, selected)) {
                markIndexStale(descriptor, incompatible.orElseThrow());
            }
            return;
        }
        boolean replace = fullReplacement || incompatible.isPresent();
        var target = selected.state() == ReadSnapshotState.EMPTY ? List.<SnapshotDataFile>of()
                : snapshotMetadata.listFilesAtSnapshot(snapshot);
        var indexed = resolveCoverage(descriptor, active, replace);
        if (indexed.isEmpty() || !nativeObservationCurrent(descriptor, snapshot, active, accessors, selected)) {
            return;
        }
        var coverage = new IndexSnapshotCoverage(target, indexed.orElseThrow());
        completeCoverageReconciliation(descriptor, config, replace, snapshot, active, null, coverage);
    }

    private Optional<ConnectorReadSelection> qualifiedNativeSelection(IndexDescriptor descriptor,
            String snapshot, IndexGenerationManifest active, ConnectorAccessorResolver accessors) {
        if (active != null && active.generation() != descriptor.generation()) return Optional.empty();
        var selected = currentNativeSelection(descriptor, snapshot, accessors).orElse(null);
        if (selected == null) return Optional.empty();
        if (active == null) {
            if (descriptor.state() == IndexState.READY
                    && nativeObservationCurrent(descriptor, snapshot, null, accessors, selected)) {
                markIndexStale(descriptor, "missing_active_generation_manifest");
            }
            return Optional.empty();
        }
        var expected = deps.buildServices().aiNative().publishedSourceProof(descriptor, active).orElse(null);
        var owner = accessors.validateSelectedSourceOwner(descriptor.catalogName(), selected);
        if (owner.isEmpty()) return Optional.empty();
        if (!active.sourceSnapshot().equals(snapshot)
                || expected == null || !expected.selectedIdentity().equals(selected.sourceIdentity())
                || !expected.ownerIdentity().equals(owner.orElseThrow().identity())
                || !IndexSourceSelection.matchesDeclaration(descriptor, selected)) {
            if (nativeObservationCurrent(descriptor, snapshot, active, accessors, selected)) {
                markIndexStale(descriptor, IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
            }
            return Optional.empty();
        }
        return Optional.of(selected);
    }

    private static Optional<ConnectorReadSelection> currentNativeSelection(IndexDescriptor descriptor,
            String snapshot, ConnectorAccessorResolver accessors) {
        return accessors.selectCurrentRead(descriptor.catalogName(),
                        new SchemaTableName(descriptor.schemaName(), descriptor.tableName()))
                .filter(selected -> selected.schemaIdentity().isPresent())
                .filter(selected -> SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT.equals(snapshot)
                        ? selected.state() == ReadSnapshotState.EMPTY
                        : selected.state() == ReadSnapshotState.SNAPSHOT
                            && snapshot.equals(Long.toString(selected.snapshotId().orElseThrow())));
    }

    private boolean nativeObservationCurrent(IndexDescriptor descriptor, String snapshot,
            IndexGenerationManifest active, ConnectorAccessorResolver accessors, ConnectorReadSelection selected) {
        return currentNativeSelection(descriptor, snapshot, accessors)
                .filter(current -> IndexSourceSelection.sameSelection(selected, current))
                .isPresent()
                && deps.metadataStore().findActiveIndexGeneration(descriptor.indexId())
                        .equals(Optional.ofNullable(active))
                && deps.metadataStore().findIndex(descriptor.indexId()).filter(descriptor::equals).isPresent();
    }

    private Optional<Boolean> completeScalarCoverage(IndexDescriptor descriptor, ConsistencyConfig config,
            String snapshot, IndexGenerationManifest active, List<SnapshotDataFile> target) {
        var proof = deps.metadataStore().inspectScalarGeneration(active);
        if (proof.state() == ScalarGenerationCoverage.State.OBSERVATION_CHANGED) return Optional.empty();
        if (proof.state() != ScalarGenerationCoverage.State.VERIFIED) {
            LOG.warn("action=scalar_publication_metadata_inconsistent indexId={} generation={}",
                    descriptor.indexId(), active.generation());
            return Optional.of(false);
        }
        var selectedRows = target.stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                SnapshotDataFile::path, SnapshotDataFile::rowCount));
        var coverage = new IndexSnapshotCoverage(target, proof.indexedRows().orElseThrow().keySet());
        if (!proof.verifiesSelectedMembers(selectedRows)) {
            LOG.warn("action=scalar_publication_source_members_inconsistent indexId={} generation={}",
                    descriptor.indexId(), active.generation());
            return Optional.of(false);
        }
        recordCoverage(descriptor, config, snapshot, coverage);
        return Optional.of(coverage.exact());
    }

    private static SnapshotAwareMetadata.SnapshotAdvance observeAdvance(IndexDescriptor descriptor,
            IndexGenerationManifest active, boolean fullReplacement, String currentSnapshot,
            SnapshotAwareMetadata snapshotMetadata) {
        if (!fullReplacement && active != null && !active.sourceSnapshot().isBlank()
                && !active.sourceSnapshot().equals(currentSnapshot)) {
            try {
                return snapshotMetadata.observeAdvance(active.sourceSnapshot(), currentSnapshot);
            } catch (SnapshotExpiredException expired) {
                // A retained current snapshot can still be rebuilt when the old lineage has expired.
                LOG.info("action=index_base_snapshot_expired indexId={} snapshot={}",
                        descriptor.indexId(), expired.snapshotId());
            }
        }
        return null;
    }

    private void reconcileObservedCoverage(IndexDescriptor descriptor, ConsistencyConfig config,
            boolean fullReplacement, String currentSnapshot, IndexGenerationManifest active,
            SnapshotAwareMetadata.SnapshotAdvance advance, SnapshotAwareMetadata snapshotMetadata) {
        boolean forward = advance != null && advance.relation() == SnapshotRelation.LEFT_ANCESTOR;
        var target = forward ? advance.targetFiles() : snapshotMetadata.listFilesAtSnapshot(currentSnapshot);
        var indexed = resolveCoverage(descriptor, active, fullReplacement);
        if (indexed.isEmpty()) {
            return;
        }
        var coverage = new IndexSnapshotCoverage(target, indexed.orElseThrow());
        completeCoverageReconciliation(descriptor, config, fullReplacement, currentSnapshot, active, advance,
                coverage);
    }

    private void completeCoverageReconciliation(IndexDescriptor descriptor, ConsistencyConfig config,
            boolean fullReplacement, String currentSnapshot, IndexGenerationManifest active,
            SnapshotAwareMetadata.SnapshotAdvance advance, IndexSnapshotCoverage coverage) {
        recordCoverage(descriptor, config, currentSnapshot, coverage);
        boolean currentManifest = active != null && active.sourceSnapshot().equals(currentSnapshot);
        if (descriptor.state() == IndexState.READY && !fullReplacement && coverage.exact() && currentManifest) {
            return;
        }
        boolean forward = advance != null && advance.relation() == SnapshotRelation.LEFT_ANCESTOR;
        var delta = !fullReplacement && forward && coverage.proves(advance.delta())
                ? advance.delta() : coverage.replacement();
        refreshSnapshot(descriptor, config, fullReplacement || currentManifest, currentSnapshot, active, delta);
    }

    /**
     * Reconciles a READY scalar publication only when its exact selected source
     * identity matches the current snapshot. Numeric snapshot equality alone
     * cannot qualify another source or Native artifact generation.
     */
    private boolean reconcileCurrentScalarCoverage(IndexDescriptor descriptor, ConsistencyConfig config,
            boolean fullReplacement, String currentSnapshot, IndexGenerationManifest active,
            ConnectorAccessorResolver accessors, SnapshotAwareMetadata metadata) {
        if (fullReplacement || descriptor.state() != IndexState.READY || active == null
                || descriptor.indexType().requiresNativeArtifact()
                || !currentSnapshot.equals(active.sourceSnapshot())
                || IndexGenerationAdmission.incompatibility(descriptor, active).isPresent()) {
            return false;
        }
        var selected = ScalarPublicationSource.retained(descriptor, active, accessors, metadata);
        if (selected.isEmpty()) return false;
        var target = accessors.selectedScalarFiles(descriptor.catalogName(), selected.orElseThrow()).stream()
                .map(IndexConsistencyChecker::toSnapshotDataFile).toList();
        var complete = completeScalarCoverage(descriptor, config, currentSnapshot, active, target);
        if (complete.isPresent() && !complete.orElseThrow()) {
            // Proved incomplete coverage cannot remain READY while waiting for
            // replacement. Existing generations, references and pins stay
            // intact; the STALE phase rebuilds the full inventory if enabled.
            markIndexStale(descriptor, CURRENT_COVERAGE_MISMATCH);
        }
        return true;
    }

    private static boolean requiresCompleteReplacement(IndexDescriptor descriptor, boolean fullReplacement,
            String currentSnapshot, ConnectorAccessorResolver accessors) {
        if (fullReplacement || !ScalarGenerationRefreshPlan.destructiveReuseCandidate(descriptor)) {
            return fullReplacement;
        }
        var selected = accessors.selectScalarRead(
                descriptor.withBuildSnapshotId(currentSnapshot, descriptor.updatedAt()));
        return !accessors.hasVisibilityIndependentScalarValues(descriptor.catalogName(), selected);
    }

    private static Optional<String> incompatibility(IndexDescriptor descriptor, IndexGenerationManifest active,
            boolean fullReplacement, ConnectorAccessorResolver accessors, SnapshotAwareMetadata metadata) {
        if (active == null) return Optional.empty();
        var incompatibility = IndexGenerationAdmission.incompatibility(descriptor, active);
        if (incompatibility.isEmpty() && !fullReplacement && !descriptor.indexType().requiresNativeArtifact()
                && ScalarPublicationSource.retained(descriptor, active, accessors, metadata).isEmpty()) {
            return Optional.of(IndexGenerationAdmission.EXACT_SCALAR_SOURCE_REQUIRED);
        }
        return incompatibility;
    }

    private Optional<Set<String>> resolveCoverage(
            IndexDescriptor descriptor, IndexGenerationManifest active, boolean fullReplacement) {
        boolean nativeArtifact = descriptor.indexType().requiresNativeArtifact();
        // A fresh Native replacement cannot reuse old coverage. Requiring
        // a damaged proof here would prevent the complete rebuild itself.
        if (active == null || (fullReplacement && nativeArtifact)) {
            return Optional.of(Set.of());
        }
        try {
            return Optional.of(coverageReader.read(descriptor, active));
        } catch (NativeIndexCoverageInvalidException invalid) {
            if (!nativeArtifact) {
                throw invalid;
            }
            LOG.warn("action=native_consistency_coverage_invalid indexId={} reason={}",
                    descriptor.indexId(), invalid.getMessage());
            // An online replacement retains READY on its old descriptor.
            // Isolate a proven untrusted base first, without retiring it or
            // releasing pins. The STALE phase obtains the new fenced state
            // and rebuilds the whole current snapshot if enabled.
            markIndexStale(descriptor, "native_publication_coverage_invalid");
            return Optional.empty();
        }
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

    private void markIndexStale(IndexDescriptor descriptor, String reason) {
        boolean updated = deps.metadataStore().updateIndexState(
                descriptor.indexId(), IndexState.STALE.name(), java.time.Instant.now(),
                reason, descriptor.updatedAt(), descriptor.state().name(),
                descriptor.generation());
        LOG.warn("action=index_marked_stale indexId={} reason={} updated={}",
                descriptor.indexId(), reason, updated);
    }

    private static SnapshotDataFile toSnapshotDataFile(DataFileInfo file) {
        return new SnapshotDataFile(file.filePath(), file.rowCount(), file.sizeBytes(), file.format());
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
