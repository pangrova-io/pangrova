package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.coordinator.enums.NativeSourceObservation;
import org.pangrova.coordinator.enums.ScalarSourceObservation;
import org.pangrova.indexing.build.DataFileInfo;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.IndexSourceAuthority;
import org.pangrova.persistence.indexing.api.metadata.CommitEventRequest;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.exception.NativeIndexCoverageInvalidException;
import org.pangrova.connector.api.index.CommitEvent;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.indexing.api.evolution.IndexSchemaRebuildPolicy;
import org.pangrova.connector.api.index.CommitListener;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.SnapshotFileDelta;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.Set;

/**
 * Receives commit events from connectors and durably records index refresh work.
 *
 * <p>{@link #onCommit(CommitEvent)} only appends to the shared commit log.
 * The elected maintenance leader polls that log and refreshes immutable index
 * generations. There is deliberately no coordinator-local processing queue:
 * failover and retry semantics come from the durable log.</p>
 *
 * <p>Implements {@link AutoCloseable} for graceful shutdown.</p>
 */
public final class IndexCommitHandler implements CommitListener, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(IndexCommitHandler.class);

    private final IndexCommitContext deps;
    private final IndexLifecycleMetrics lifecycleMetrics;
    private final MaintenanceLeaderElection leaderElection;
    private final CommitLogPoller commitLogPoller;
    private final IndexGenerationRefresher generationRefresher;
    private final IndexGenerationCoverageReader coverageReader;
    private final java.util.concurrent.CopyOnWriteArrayList<CommitListener>
            durableCommitProcessors = new java.util.concurrent.CopyOnWriteArrayList<>();
    private volatile boolean running = true;

    /** Creates a commit handler without an external maintenance leader gate. */
    public IndexCommitHandler(IndexCommitContext deps, IndexLifecycleMetrics lifecycleMetrics,
                              int pollBatchSize) {
        this(deps, lifecycleMetrics, null, pollBatchSize);
    }

    /** Creates a commit handler whose poller is gated by the maintenance leader lease. */
    public IndexCommitHandler(IndexCommitContext deps, IndexLifecycleMetrics lifecycleMetrics,
                              MaintenanceLeaderElection leaderElection,
                              int pollBatchSize) {
        this.deps = deps;
        this.lifecycleMetrics = lifecycleMetrics;
        this.leaderElection = leaderElection;
        if (pollBatchSize <= 0) {
            throw new IllegalArgumentException("pollBatchSize must be positive");
        }
        this.generationRefresher = new IndexGenerationRefresher(deps, lifecycleMetrics);
        this.coverageReader = new IndexGenerationCoverageReader(deps.metadataStore());
        this.commitLogPoller = new CommitLogPoller(
                deps, leaderElection, pollBatchSize, this::processTableCommit);
    }

    @Override
    public void onCommit(CommitEvent event) {
        if (!running) {
            throw new IllegalStateException("Index commit handler is closed");
        }
        if (lifecycleMetrics != null) {
            lifecycleMetrics.recordCommitEventReceived();
        }
        // F-COORD-FEAT-07: onCommit only persists to the shared commit log.
        // Processing is exclusively driven by the CommitLogPoller, eliminating
        // the double-processing path where both the local queue and the poller
        // would process the same event.
        persistToCommitLog(event);
    }

    private void persistToCommitLog(CommitEvent event) {
        deps.metadataStore().recordCommitEvent(new CommitEventRequest(
                event.tenantId(),
                event.catalogName(), event.schemaName(), event.tableName(),
                event.snapshotId(),
                CommitFileListCodec.encode(event.addedFiles()),
                CommitFileListCodec.encode(event.removedFiles()),
                event.eventType().name(), Instant.now(), event.commitFingerprint()));
    }

    void processTableCommit(MergedCommitFiles files) {
        IndexMetadataStore store = deps.metadataStore();
        boolean buildSucceeded = switch (files.eventType) {
            case APPEND -> refreshPublishedGenerations(store, files);
            case OVERWRITE, COMPACT -> {
                boolean refreshed = refreshPublishedGenerations(store, files);
                if (refreshed) deleteRemovedFileStatistics(store, files);
                yield refreshed;
            }
            case DELETE, MERGE -> {
                invalidateDestructiveCommit(store, files);
                yield true;
            }
        };
        if (!buildSucceeded) {
            throw new IllegalStateException(
                    "Index generation refresh did not complete for table "
                            + files.catalog + "." + files.schema + "." + files.table);
        }
        CommitEvent replayed = new CommitEvent(
                files.tenantId, files.catalog, files.schema, files.table,
                files.addedFiles, files.removedFiles, Instant.now(),
                files.snapshotId, files.eventType, files.commitFingerprint);
        for (CommitListener processor : durableCommitProcessors) {
            processor.onCommit(replayed);
        }
    }

    /**
     * Adds an idempotent processor to the durable commit-log barrier.
     * The log entry is acknowledged only after every processor succeeds.
     */
    public void registerDurableCommitProcessor(CommitListener processor) {
        durableCommitProcessors.add(java.util.Objects.requireNonNull(
                processor, "processor must not be null"));
    }

    private boolean refreshPublishedGenerations(
            IndexMetadataStore store, MergedCommitFiles files) {
        List<IndexDescriptor> readyIndexes = store.findIndexesByTable(
                files.tenantId, files.catalog, files.schema, files.table).stream()
                .filter(descriptor -> descriptor.state() == IndexState.READY)
                .toList();
        if (readyIndexes.isEmpty()) {
            return true;
        }
        if (!files.addedFiles.isEmpty()) {
            var firstAccessors = IndexSourceAuthority.forDescriptor(
                    store, deps.buildServices(), deps.connectorAccessorResolver(), readyIndexes.get(0));
            collectFileStatistics(store, files, firstAccessors);
        }
        boolean allRefreshed = true;
        for (IndexDescriptor descriptor : readyIndexes) {
            var accessors = IndexSourceAuthority.forDescriptor(
                    store, deps.buildServices(), deps.connectorAccessorResolver(), descriptor);
            SnapshotAwareMetadata snapshotMetadata = accessors.resolveSnapshotAwareMetadata(
                    files.catalog, files.schema, files.table);
            if (snapshotMetadata == null) {
                markIndexStale(store, descriptor, "snapshot_metadata_unavailable");
                continue;
            }
            IndexRefreshInput input = resolveRefreshInput(store, snapshotMetadata, descriptor, files);
            if (input == null) {
                continue;
            }
            IndexDescriptor refreshBase = input.isolateUntrustedNativeBase()
                    ? isolateUntrustedNativeBase(store, descriptor) : descriptor;
            if (!generationRefresher.refresh(refreshBase, input)) {
                // Independent indexes may still make progress. Retain the
                // commit-log barrier until every deferred refresh succeeds.
                allRefreshed = false;
            }
        }
        if (!allRefreshed) logBuildDeferred(files);
        return allRefreshed;
    }

    IndexRefreshInput resolveRefreshInput(
            IndexMetadataStore store,
            SnapshotAwareMetadata snapshotMetadata,
            IndexDescriptor descriptor,
            MergedCommitFiles event) {
        IndexGenerationManifest active = store.findActiveIndexGeneration(
                descriptor.indexId()).orElse(null);
        if (active == null) {
            markIndexStale(store, descriptor, "missing_active_generation_manifest");
            return null;
        }
        if (descriptor.indexType().requiresNativeArtifact()) {
            return resolveNativeRefreshInput(store, snapshotMetadata, descriptor, active, event);
        }
        if (!admitScalarEvent(store, descriptor, active)) return null;
        if (active.sourceSnapshot().isBlank()) {
            var target = emptyPublicationTarget(store, descriptor, active);
            return target == null ? null : recoverCurrentSnapshot(store, snapshotMetadata, descriptor, active,
                    event, false, "source_empty_to_snapshot");
        }
        boolean legacy = IndexGenerationAdmission.incompatibility(descriptor, active).isPresent();
        if (legacy || !matchesScalarBase(store, descriptor, active, snapshotMetadata)) {
            return recoverCurrentSnapshot(store, snapshotMetadata, descriptor, active, event,
                    true, IndexGenerationAdmission.EXACT_SCALAR_SOURCE_REQUIRED);
        }
        return resolveSnapshotRefreshInput(store, snapshotMetadata, descriptor, active, event, legacy);
    }

    private IndexRefreshInput resolveNativeRefreshInput(IndexMetadataStore store, SnapshotAwareMetadata metadata,
            IndexDescriptor descriptor, IndexGenerationManifest active, MergedCommitFiles event) {
        String snapshot = metadata.currentSnapshotId().orElse(
                org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT);
        if (!admitNativeEvent(store, descriptor, active, snapshot)) return null;
        if (NativeSourceTransition.isEmptyBase(descriptor, active)) {
            var target = metadata.currentSnapshotFiles();
            if (target.isEmpty()) return null;
            if (!target.orElseThrow().snapshotId().equals(snapshot)) {
                throw new IllegalStateException("Native source changed during first-snapshot event observation");
            }
            return replacementInput(descriptor, active, snapshot, target.orElseThrow().files());
        }
        boolean legacy = IndexGenerationAdmission.incompatibility(descriptor, active).isPresent();
        return resolveSnapshotRefreshInput(store, metadata, descriptor, active, event, legacy);
    }

    private IndexRefreshInput resolveSnapshotRefreshInput(IndexMetadataStore store, SnapshotAwareMetadata metadata,
            IndexDescriptor descriptor, IndexGenerationManifest active, MergedCommitFiles event, boolean legacy) {
        if (coversQualifiedSnapshot(active, event.snapshotId, legacy)) return null;
        if (active.sourceSnapshot().isBlank() || active.sourceSnapshot().equals(event.snapshotId)) {
            return recoverCurrentSnapshot(store, metadata, descriptor, active,
                    event, legacy, "source_replacement_required");
        }
        return resolveForwardRefresh(store, metadata, descriptor, active, event, legacy);
    }

    private IndexRefreshInput resolveForwardRefresh(IndexMetadataStore store, SnapshotAwareMetadata snapshotMetadata,
            IndexDescriptor descriptor, IndexGenerationManifest active, MergedCommitFiles event, boolean legacy) {
        String replacementReason;
        try {
            var current = snapshotMetadata.currentSnapshotId();
            if (current.isEmpty()) {
                markIndexStale(store, descriptor, "source_snapshot_unavailable");
                return null;
            }
            String currentSnapshot = current.orElseThrow();
            if (coversQualifiedSnapshot(active, currentSnapshot, legacy)) {
                return null; // A delayed or abandoned-branch event cannot unpublish current coverage.
            }
            var advance = snapshotMetadata.observeAdvance(active.sourceSnapshot(), event.snapshotId);
            if (advance.relation() == SnapshotRelation.SAME) return null;
            if (advance.relation() == SnapshotRelation.RIGHT_ANCESTOR) {
                // Ignore an older event only when the published base still
                // belongs to the current lineage. A rollback to that older
                // snapshot requires replacement, not reuse or an ignored event.
                if (isSupersededHistoricalEvent(snapshotMetadata, active.sourceSnapshot(),
                        event.snapshotId, currentSnapshot)) {
                    LOG.info("action=stale_commit_event_ignored indexId={} activeSnapshot={} eventSnapshot={}",
                            descriptor.indexId(), active.sourceSnapshot(), event.snapshotId);
                    return null;
                }
                replacementReason = "source_snapshot_rolled_back";
            } else if (advance.relation() == SnapshotRelation.DIVERGED) {
                replacementReason = "source_snapshot_lineage_diverged";
            } else if (!isCurrentLineage(snapshotMetadata, event.snapshotId, currentSnapshot)) {
                // The event is forward from the base, but not causal to the
                // current table. Never rebuild an abandoned branch.
                replacementReason = "source_commit_abandoned_branch";
            } else {
                // Ordinary current/causal event: retain its exact immutable
                // delta and complete target inventory observed together.
                return legacy ? replacementInput(descriptor, active, event.snapshotId, advance.targetFiles())
                        : validatedDelta(descriptor, active, event, advance);
            }
        } catch (SnapshotExpiredException expired) {
            // An old durable event is still replayed to other processors, but
            // index maintenance must not retry its unreadable history forever.
            replacementReason = "source_snapshot_history_expired";
        }
        // Keep this outside the catch: an unavailable current observation
        // itself must fail closed and be retried rather than acknowledged.
        return recoverCurrentSnapshot(store, snapshotMetadata, descriptor, active,
                event, legacy, replacementReason);
    }

    /**
     * An event cannot turn an unknown or recreated empty publication into
     * ownership of another table. The current exact owner authorizes a full
     * first-snapshot build, never the reuse of old mappings.
     */
    private ConnectorReadSelection emptyPublicationTarget(IndexMetadataStore store,
            IndexDescriptor descriptor, IndexGenerationManifest active) {
        var accessors = IndexSourceAuthority.forDescriptor(
                store, deps.buildServices(), deps.connectorAccessorResolver(), descriptor);
        var selected = ScalarPublicationSource.current(descriptor, accessors).orElse(null);
        if (selected == null || !ScalarPublicationSource.matchesEmptyBase(descriptor, active, accessors, selected)) {
            markIndexStale(store, descriptor, IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
            return null;
        }
        return selected.state() == ReadSnapshotState.EMPTY ? null : selected;
    }

    private boolean matchesScalarBase(IndexMetadataStore store, IndexDescriptor descriptor,
            IndexGenerationManifest active, SnapshotAwareMetadata metadata) {
        var accessors = IndexSourceAuthority.forDescriptor(
                store, deps.buildServices(), deps.connectorAccessorResolver(), descriptor);
        return ScalarPublicationSource.retained(descriptor, active, accessors, metadata).isPresent();
    }

    private static boolean coversQualifiedSnapshot(
            IndexGenerationManifest active, String snapshot, boolean legacy) {
        return !legacy && active.sourceSnapshot().equals(snapshot);
    }

    private static boolean isCurrentLineage(
            SnapshotAwareMetadata metadata, String snapshot, String currentSnapshot) {
        return snapshot.equals(currentSnapshot)
                || metadata.relation(snapshot, currentSnapshot) == SnapshotRelation.LEFT_ANCESTOR;
    }

    private static boolean isSupersededHistoricalEvent(
            SnapshotAwareMetadata metadata, String activeSnapshot, String eventSnapshot, String currentSnapshot) {
        return !eventSnapshot.equals(currentSnapshot)
                && metadata.relation(activeSnapshot, currentSnapshot) == SnapshotRelation.LEFT_ANCESTOR;
    }

    private IndexRefreshInput recoverCurrentSnapshot(
            IndexMetadataStore store, SnapshotAwareMetadata metadata,
            IndexDescriptor descriptor, IndexGenerationManifest active,
            MergedCommitFiles event, boolean legacy, String reason) {
        var current = metadata.currentSnapshotFiles();
        if (current.isEmpty()) {
            markIndexStale(store, descriptor, "source_snapshot_unavailable");
            return null;
        }
        var target = current.orElseThrow();
        if (coversQualifiedSnapshot(active, target.snapshotId(), legacy)) {
            LOG.info("action=unreadable_commit_event_superseded indexId={} eventSnapshot={} currentSnapshot={}",
                    descriptor.indexId(), event.snapshotId, target.snapshotId());
            return null;
        }
        LOG.info("action=commit_history_full_replacement indexId={} eventSnapshot={} currentSnapshot={} reason={}",
                descriptor.indexId(), event.snapshotId, target.snapshotId(), reason);
        return replacementInput(descriptor, active, target.snapshotId(), target.files());
    }

    private IndexRefreshInput validatedDelta(
            IndexDescriptor descriptor,
            IndexGenerationManifest active,
            MergedCommitFiles event,
            SnapshotAwareMetadata.SnapshotAdvance advance) {
        var delta = advance.delta();
        IndexSnapshotCoverage coverage;
        try {
            coverage = new IndexSnapshotCoverage(advance.targetFiles(), coverageReader.read(descriptor, active));
        } catch (NativeIndexCoverageInvalidException invalid) {
            if (!descriptor.indexType().requiresNativeArtifact()) {
                throw invalid;
            }
            // Fresh Native replacement never reuses prior source mappings.
            // Preserve the prior publication and pins; only the complete
            // target inventory can authorize the next generation.
            LOG.warn("action=native_commit_coverage_invalid indexId={} action=full_replacement reason={}",
                    descriptor.indexId(), invalid.getMessage());
            return refreshInput(event.snapshotId,
                    fullReplacement(descriptor, active, advance.targetFiles()), true, true);
        }
        if (!coverage.proves(delta)) {
            LOG.warn("action=commit_delta_validation_failed indexId={} action=full_replacement", descriptor.indexId());
            return refreshInput(event.snapshotId, coverage.replacement(), true);
        }
        logEventDrift(descriptor.indexId(), event, delta);
        return refreshInput(event.snapshotId, delta, false);
    }

    private IndexRefreshInput replacementInput(IndexDescriptor descriptor,
            IndexGenerationManifest active, String snapshot, List<SnapshotDataFile> targetFiles) {
        return refreshInput(snapshot, fullReplacement(descriptor, active, targetFiles), true);
    }

    private static IndexRefreshInput refreshInput(String snapshot, SnapshotFileDelta delta, boolean forceReplacement) {
        return refreshInput(snapshot, delta, forceReplacement, false);
    }

    private static IndexRefreshInput refreshInput(String snapshot, SnapshotFileDelta delta,
            boolean forceReplacement, boolean isolateUntrustedNativeBase) {
        return new IndexRefreshInput(snapshot,
                delta.added().stream().map(IndexCommitHandler::toDataFileInfo).toList(),
                delta.removed(), forceReplacement, isolateUntrustedNativeBase);
    }

    private static IndexDescriptor isolateUntrustedNativeBase(
            IndexMetadataStore store, IndexDescriptor descriptor) {
        String reason = "native_publication_coverage_invalid";
        Instant isolatedAt = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        boolean isolated = store.updateIndexState(descriptor.indexId(), IndexState.STALE.name(), isolatedAt,
                reason, descriptor.updatedAt(), descriptor.state().name(), descriptor.generation());
        if (!isolated) {
            throw new IllegalStateException("Native index changed during coverage isolation: " + descriptor.indexId());
        }
        // Never reuse the READY reservation fence after isolating its proof.
        // Rebuild starts from the exact persisted STALE descriptor instead.
        return store.findIndex(descriptor.indexId())
                .filter(current -> current.state() == IndexState.STALE
                        && current.generation() == descriptor.generation()
                        && current.updatedAt().equals(isolatedAt)
                        && reason.equals(current.staleReason()))
                .orElseThrow(() -> new IllegalStateException(
                        "Native index changed after coverage isolation: " + descriptor.indexId()));
    }

    private SnapshotFileDelta fullReplacement(
            IndexDescriptor descriptor,
            IndexGenerationManifest active,
            List<SnapshotDataFile> targetFiles) {
        // Native durable replacement builds the complete target snapshot and
        // does not copy mappings from the old generation. Requiring untrusted
        // old coverage here would prevent recovery of a damaged publication.
        Set<String> indexed = descriptor.indexType().requiresNativeArtifact()
                ? Set.of() : coverageReader.read(descriptor, active);
        return new IndexSnapshotCoverage(targetFiles, indexed).replacement();
    }

    private static DataFileInfo toDataFileInfo(SnapshotDataFile file) {
        return new DataFileInfo(
                file.path(), file.rowCount(), file.sizeBytes(), file.format());
    }

    private static void logEventDrift(
            String indexId, MergedCommitFiles event, SnapshotFileDelta actual) {
        Set<String> actualAdded = actual.added().stream()
                .map(SnapshotDataFile::path)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        if (!actualAdded.equals(Set.copyOf(event.addedFiles))
                || !Set.copyOf(actual.removed()).equals(Set.copyOf(event.removedFiles))) {
            LOG.warn("action=commit_event_diff_mismatch indexId={} eventSnapshot={} "
                            + "eventAdded={} actualAdded={} eventRemoved={} actualRemoved={}",
                    indexId, event.snapshotId, event.addedFiles.size(), actualAdded.size(),
                    event.removedFiles.size(), actual.removed().size());
        }
    }

    /**
     * Extracts file-level column statistics from the connector and persists them
     * to the metadata store for L0 pruning (Req 2.AC3).
     */
    void collectFileStatistics(IndexMetadataStore store, MergedCommitFiles files) {
        collectFileStatistics(store, files, deps.connectorAccessorResolver());
    }

    private void collectFileStatistics(IndexMetadataStore store, MergedCommitFiles files,
                                       ConnectorAccessorResolver accessors) {
        try {
            List<org.pangrova.connector.api.index.statistics.DataFileStatistics> statistics =
                    accessors.resolveFileStatistics(
                            files.catalog, files.schema, files.table, files.snapshotId, files.addedFiles);
            if (statistics.isEmpty()) {
                LOG.debug("action=no_file_statistics catalog={} schema={} table={} files={}",
                        files.catalog, files.schema, files.table, files.addedFiles.size());
                return;
            }
            store.batchInsertFileStatistics(
                    files.tenantId, files.catalog, files.schema, files.table, statistics);
            LOG.info("action=file_statistics_collected catalog={} schema={} table={} "
                            + "filesRequested={} statsReturned={}",
                    files.catalog, files.schema, files.table,
                    files.addedFiles.size(), statistics.size());
        } catch (org.pangrova.security.api.exception.AccessDeniedException denied) {
            // Missing or revoked maintenance authority is not a best-effort
            // statistics failure: the durable commit event must remain pending.
            throw denied;
        } catch (Exception e) {
            // Statistics collection failure must not block index builds (best-effort)
            LOG.warn("action=file_statistics_collection_failed catalog={} schema={} table={} error={}",
                    files.catalog, files.schema, files.table, e.getMessage());
        }
    }

    private void deleteRemovedFileStatistics(
            IndexMetadataStore store, MergedCommitFiles files) {
        if (files.removedFiles.isEmpty()) {
            return;
        }
        try {
            store.deleteFileStatistics(
                    files.tenantId, files.catalog, files.schema, files.table, files.removedFiles);
            LOG.debug("action=file_statistics_deleted catalog={} schema={} table={} removedFiles={}",
                    files.catalog, files.schema, files.table, files.removedFiles.size());
        } catch (Exception e) {
            LOG.warn("action=file_statistics_delete_failed catalog={} schema={} table={} error={}",
                    files.catalog, files.schema, files.table, e.getMessage());
        }
    }

    private void invalidateDestructiveCommit(IndexMetadataStore store, MergedCommitFiles files) {
        for (IndexDescriptor descriptor : store.findIndexesByTable(
                files.tenantId, files.catalog, files.schema, files.table)) {
            invalidateDestructiveIndex(store, descriptor, files);
        }
    }

    private void invalidateDestructiveIndex(IndexMetadataStore store, IndexDescriptor descriptor,
            MergedCommitFiles files) {
        if (descriptor.state() != IndexState.READY) return;
        var active = store.findActiveIndexGeneration(descriptor.indexId()).orElse(null);
        if (active == null) {
            markIndexStale(store, descriptor, "missing_active_generation_manifest");
            return;
        }
        if (descriptor.indexType().requiresNativeArtifact()) {
            invalidateNativeDestructiveIndex(store, descriptor, active, files);
            return;
        }
        if (!admitScalarEvent(store, descriptor, active)) return;
        if (active.sourceSnapshot().isBlank()) {
            if (emptyPublicationTarget(store, descriptor, active) != null) {
                markIndexStale(store, descriptor, "source_delete_commit");
            }
            return;
        }
        if (markIncompatible(store, descriptor, active)) return;
        var accessors = IndexSourceAuthority.forDescriptor(
                store, deps.buildServices(), deps.connectorAccessorResolver(), descriptor);
        var metadata = accessors.resolveSnapshotAwareMetadata(files.catalog, files.schema, files.table);
        if (metadata == null) {
            markIndexStale(store, descriptor, "snapshot_metadata_unavailable");
            return;
        }
        if (ScalarPublicationSource.retained(descriptor, active, accessors, metadata).isEmpty()) {
            markIndexStale(store, descriptor, IndexGenerationAdmission.EXACT_SCALAR_SOURCE_REQUIRED);
            return;
        }
        if (!active.sourceSnapshot().equals(files.snapshotId)) {
            invalidateDestructiveAdvance(store, descriptor, active, metadata, files);
        }
    }

    private void invalidateNativeDestructiveIndex(IndexMetadataStore store, IndexDescriptor descriptor,
            IndexGenerationManifest active, MergedCommitFiles files) {
        var accessors = IndexSourceAuthority.forDescriptor(
                store, deps.buildServices(), deps.connectorAccessorResolver(), descriptor);
        var metadata = accessors.resolveSnapshotAwareMetadata(files.catalog, files.schema, files.table);
        if (metadata == null) {
            throw new IllegalStateException("Native destructive source observation is unavailable");
        }
        String snapshot = metadata.currentSnapshotId().orElse(
                org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT);
        if (!admitNativeEvent(store, descriptor, active, snapshot)) return;
        if (NativeSourceTransition.isEmptyBase(descriptor, active)) {
            if (!snapshot.equals(active.sourceSnapshot())) {
                markIndexStale(store, descriptor, "source_delete_commit");
            }
            return;
        }
        if (!markIncompatible(store, descriptor, active) && !active.sourceSnapshot().equals(files.snapshotId)) {
            invalidateDestructiveAdvance(store, descriptor, active, metadata, files);
        }
    }

    private boolean markIncompatible(
            IndexMetadataStore store, IndexDescriptor descriptor, IndexGenerationManifest active) {
        var incompatible = IndexGenerationAdmission.incompatibility(descriptor, active);
        incompatible.ifPresent(reason -> markIndexStale(store, descriptor, reason));
        return incompatible.isPresent();
    }

    private boolean admitScalarEvent(IndexMetadataStore store, IndexDescriptor descriptor,
            IndexGenerationManifest active) {
        var accessors = IndexSourceAuthority.forDescriptor(
                store, deps.buildServices(), deps.connectorAccessorResolver(), descriptor);
        var observed = ScalarPublicationSource.observeCurrent(store, descriptor, active, accessors);
        if (observed == ScalarSourceObservation.UNAVAILABLE) {
            throw new IllegalStateException("Scalar source owner evidence is unavailable");
        }
        if (observed == ScalarSourceObservation.UNQUALIFIED) {
            markIndexStale(store, descriptor, IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
            return false;
        }
        return true;
    }

    private boolean admitNativeEvent(IndexMetadataStore store, IndexDescriptor descriptor,
            IndexGenerationManifest active, String snapshot) {
        var accessors = IndexSourceAuthority.forDescriptor(
                store, deps.buildServices(), deps.connectorAccessorResolver(), descriptor);
        var observation = NativeSourceTransition.observe(store, deps.buildServices(),
                descriptor, active, accessors, snapshot);
        if (observation == NativeSourceObservation.UNAVAILABLE) {
            throw new IllegalStateException("Native source owner evidence is unavailable");
        }
        if (observation == NativeSourceObservation.UNQUALIFIED) {
            markIndexStale(store, descriptor, IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
            return false;
        }
        return true;
    }

    private void invalidateDestructiveAdvance(IndexMetadataStore store, IndexDescriptor descriptor,
            IndexGenerationManifest active, SnapshotAwareMetadata metadata, MergedCommitFiles files) {
        var current = metadata.currentSnapshotId();
        if (current.isEmpty()) {
            markIndexStale(store, descriptor, "source_snapshot_unavailable");
            return;
        }
        String currentSnapshot = current.orElseThrow();
        if (active.sourceSnapshot().equals(currentSnapshot)) {
            return; // Includes a rolled-back branch's late destructive event.
        }
        if (active.sourceSnapshot().isBlank()) {
            markIndexStale(store, descriptor, "source_delete_commit");
            return;
        }
        try {
            var lineage = metadata.relation(active.sourceSnapshot(), files.snapshotId);
            if (lineage == SnapshotRelation.SAME) return;
            if (lineage == SnapshotRelation.RIGHT_ANCESTOR
                    && isSupersededHistoricalEvent(metadata, active.sourceSnapshot(),
                            files.snapshotId, currentSnapshot)) {
                return; // The newer base still belongs to current history.
            }
            markIndexStale(store, descriptor, "source_delete_commit");
        } catch (SnapshotExpiredException expired) {
            // Current source drift is established, but the intervening
            // destructive history is not. Rebuild rather than reuse.
            markIndexStale(store, descriptor, "source_snapshot_history_expired");
        }
    }

    private void markIndexStale(
            IndexMetadataStore store, IndexDescriptor descriptor, String reason) {
        boolean updated = store.updateIndexState(
                descriptor.indexId(), IndexState.STALE.name(), Instant.now(), reason,
                descriptor.updatedAt(), descriptor.state().name(), descriptor.generation());
        LOG.info("action=index_marked_stale indexId={} reason={} updated={}",
                descriptor.indexId(), reason, updated);
        if (!updated) {
            // The durable event is not acknowledged on an unproven state
            // transition. Replay re-evaluates the new descriptor and generation.
            throw new IllegalStateException("Index changed during commit invalidation: " + descriptor.indexId());
        }
    }

    private void logBuildDeferred(MergedCommitFiles files) {
        if (lifecycleMetrics != null) {
            lifecycleMetrics.recordCommitBuildDeferred();
        }
        LOG.info("action=commit_build_deferred catalog={} schema={} table={} reason=pool_saturated",
                files.catalog, files.schema, files.table);
    }

    @Override
    public void close() {
        running = false;
        commitLogPoller.close();
        LOG.info("action=commit_handler_shutdown");
    }

    /**
     * Resumes commit-log polling. Delegates to the internal CommitLogPoller.
     * Called when this node becomes maintenance leader.
     */
    public void startPolling() {
        commitLogPoller.startPolling();
    }

    /**
     * Pauses commit-log polling. Delegates to the internal CommitLogPoller.
     * Called when this node loses maintenance leadership.
     */
    public void stopPolling() {
        commitLogPoller.stopPolling();
    }

    void pollCommitLogOnce() {
        commitLogPoller.pollCommitLog();
    }

    /** Merged added/removed files for a single table across multiple events. */
    static final class MergedCommitFiles {
        final String tenantId;
        final String catalog;
        final String schema;
        final String table;
        final List<String> addedFiles;
        final List<String> removedFiles;
        final CommitEventType eventType;
        final String snapshotId;
        final String commitFingerprint;

        MergedCommitFiles(String tenantId, String catalog, String schema, String table,
                          List<String> addedFiles, List<String> removedFiles,
                          CommitEventType eventType, String snapshotId, String commitFingerprint) {
            if (tenantId == null || tenantId.isBlank()
                    || catalog == null || catalog.isBlank()
                    || schema == null || schema.isBlank()
                    || table == null || table.isBlank()
                    || snapshotId == null || snapshotId.isBlank()
                    || eventType == null) {
                throw new IllegalArgumentException(
                        "Commit table, snapshot, and event type are required");
            }
            this.tenantId = tenantId;
            this.catalog = catalog;
            this.schema = schema;
            this.table = table;
            this.addedFiles = List.copyOf(addedFiles);
            this.removedFiles = List.copyOf(removedFiles);
            this.eventType = eventType;
            this.snapshotId = snapshotId;
            this.commitFingerprint = commitFingerprint;
        }
    }
}
