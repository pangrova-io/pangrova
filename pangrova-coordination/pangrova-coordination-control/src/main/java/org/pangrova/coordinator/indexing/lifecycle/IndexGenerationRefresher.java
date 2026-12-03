package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.coordinator.exception.ScalarPublicationMetadataInvalidException;
import org.pangrova.coordinator.enums.NativeSourceObservation;
import org.pangrova.coordinator.enums.ScalarSourceObservation;
import org.pangrova.indexing.build.BuildMappingPersister;
import org.pangrova.coordinator.indexing.IndexGenerationPublisher;
import org.pangrova.indexing.api.exception.ScalarIndexValueContractException;
import org.pangrova.coordinator.indexing.ddl.DurableIndexBuildService;
import org.pangrova.coordinator.indexing.ddl.IndexSourceAuthority;
import org.pangrova.indexing.build.DataFileInfo;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.build.IndexBuildResult;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.coordinator.indexing.ScalarSelectedSource;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.connector.IndexSourceSelection;
import org.pangrova.indexing.api.evolution.IndexSchemaRebuildPolicy;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.descriptor.IndexDescriptorTransitions;
import org.pangrova.indexing.api.enums.IndexState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;

/** Builds and atomically publishes an immutable online replacement generation. */
final class IndexGenerationRefresher {

    private static final Logger LOG = LoggerFactory.getLogger(IndexGenerationRefresher.class);

    private final IndexCommitContext deps;
    private final IndexLifecycleMetrics lifecycleMetrics;

    IndexGenerationRefresher(
            IndexCommitContext deps, IndexLifecycleMetrics lifecycleMetrics) {
        this.deps = deps;
        this.lifecycleMetrics = lifecycleMetrics;
    }

    boolean refresh(IndexDescriptor descriptor, IndexRefreshInput input) {
        if (IndexSchemaRebuildPolicy.requiresExplicitRebuild(descriptor)) {
            return false;
        }
        String sourceSnapshot = input.sourceSnapshot();
        if (input.emptySource().isPresent() && descriptor.indexType().requiresNativeArtifact()) {
            throw new IllegalArgumentException("Empty scalar refresh cannot submit Native artifacts");
        }
        IndexMetadataStore store = deps.metadataStore();
        if (!admitSourceBase(store, descriptor, input)) return false;
        if (!input.forceReplacement() && descriptor.state() == IndexState.READY
                && isAlreadyPublished(store, descriptor, sourceSnapshot)) {
            return true;
        }
        return refreshAdmitted(store, descriptor, input);
    }

    /** Incarnation evidence is required before reserving a replacement build. */
    private boolean admitSourceBase(IndexMetadataStore store, IndexDescriptor descriptor, IndexRefreshInput input) {
        var active = store.findActiveIndexGeneration(descriptor.indexId()).orElse(null);
        if (descriptor.indexType().requiresNativeArtifact()) {
            return admitNativeBase(store, descriptor, input, active);
        }
        return admitScalarBase(store, descriptor, input, active);
    }

    private boolean admitScalarBase(IndexMetadataStore store, IndexDescriptor descriptor,
            IndexRefreshInput input, IndexGenerationManifest active) {
        var accessors = IndexSourceAuthority.forDescriptor(
                store, deps.buildServices(), deps.connectorAccessorResolver(), descriptor);
        var selected = input.emptySource().isPresent()
                ? ScalarPublicationSource.current(descriptor, accessors).orElse(null)
                : accessors.selectScalarRead(
                        descriptor.withBuildSnapshotId(input.sourceSnapshot(), descriptor.updatedAt()));
        if (selected == null || selected.schemaIdentity().isEmpty()) return false;
        if (input.emptySource().isPresent()
                && !IndexSourceSelection.sameSelection(input.emptySource().orElseThrow(), selected)) {
            return false;
        }
        if (!IndexSourceSelection.matchesDeclaration(descriptor, selected)) {
            isolate(store, descriptor, IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
            return false;
        }
        var target = ScalarPublicationSource.capture(descriptor, accessors, selected);
        var observation = ScalarPublicationSource.observe(descriptor, active, target);
        if (!store.findActiveIndexGeneration(descriptor.indexId()).equals(Optional.ofNullable(active))
                || !store.findIndex(descriptor.indexId()).filter(descriptor::equals).isPresent()) return false;
        if (observation == ScalarSourceObservation.UNQUALIFIED) {
            isolate(store, descriptor, IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
        }
        return observation == ScalarSourceObservation.QUALIFIED;
    }

    private boolean admitNativeBase(IndexMetadataStore store, IndexDescriptor descriptor,
            IndexRefreshInput input, IndexGenerationManifest active) {
        if (active == null && descriptor.lastIndexedSnapshotId() == null) return true;
        if (NativeSourceTransition.isEmptyBase(descriptor, active) && !input.forceReplacement()) {
            throw new IllegalArgumentException("Native first-snapshot refresh must be a full replacement");
        }
        var accessors = IndexSourceAuthority.forDescriptor(
                store, deps.buildServices(), deps.connectorAccessorResolver(), descriptor);
        String observedSnapshot = input.sourceSnapshot();
        String priorSnapshot = active == null ? descriptor.lastIndexedSnapshotId() : active.sourceSnapshot();
        if (!priorSnapshot.equals(observedSnapshot)) {
            // Existing causal event replay may target a retained historical
            // snapshot. Check actual current ownership now; submission will
            // also require the exact selected target under its retained scope.
            var metadata = accessors.resolveSnapshotAwareMetadata(
                    descriptor.catalogName(), descriptor.schemaName(), descriptor.tableName());
            if (metadata == null) return false;
            observedSnapshot = metadata.currentSnapshotId().orElse(
                    org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT);
            if (!input.sourceSnapshot().equals(observedSnapshot)
                    && (observedSnapshot.equals(priorSnapshot)
                        || org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT
                                .equals(observedSnapshot)
                        || metadata.relation(input.sourceSnapshot(), observedSnapshot)
                                != org.pangrova.connector.api.enums.SnapshotRelation.LEFT_ANCESTOR)) {
                return false;
            }
        }
        var observation = NativeSourceTransition.observe(store, deps.buildServices(),
                descriptor, active, accessors, observedSnapshot);
        if (observation == NativeSourceObservation.UNQUALIFIED) {
            isolate(store, descriptor, IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
        }
        return observation == NativeSourceObservation.QUALIFIED;
    }

    private static Optional<IndexDescriptor> isolate(
            IndexMetadataStore store, IndexDescriptor descriptor, String reason) {
        Instant isolatedAt = Instant.now().truncatedTo(ChronoUnit.MICROS);
        if (!store.updateIndexState(descriptor.indexId(), IndexState.STALE.name(), isolatedAt, reason,
                descriptor.updatedAt(), descriptor.state().name(), descriptor.generation())) {
            return Optional.empty();
        }
        return store.findIndex(descriptor.indexId())
                .filter(current -> current.state() == IndexState.STALE
                        && current.generation() == descriptor.generation()
                        && current.updatedAt().equals(isolatedAt)
                        && reason.equals(current.staleReason()));
    }

    private boolean refreshAdmitted(IndexMetadataStore store, IndexDescriptor descriptor, IndexRefreshInput input) {
        String sourceSnapshot = input.sourceSnapshot();
        IndexBuildCoordinator coordinator = deps.buildServices().dataSkipping();
        boolean nativeArtifact = DurableIndexBuildService.supports(descriptor);
        if (!nativeArtifact && !coordinator.canAcceptBuild(descriptor.tenantId())) {
            return false;
        }
        int nextGeneration = Math.addExact(descriptor.generation(), 1);
        // Keep the reservation timestamp identical to the persisted publication fence.
        Instant startedAt = Instant.now().truncatedTo(ChronoUnit.MICROS);
        String nativeAttempt = nativeArtifact ? java.util.UUID.randomUUID().toString() : null;
        boolean started = nativeAttempt == null ? store.beginIndexGeneration(
                descriptor.indexId(), nextGeneration, sourceSnapshot,
                startedAt, descriptor.updatedAt(), descriptor.state(), descriptor.generation())
                : store.beginNativeIndexGeneration(descriptor.indexId(), nextGeneration, sourceSnapshot,
                        startedAt, descriptor.updatedAt(), descriptor.state(), descriptor.generation(),
                        null, nativeAttempt);
        if (!started) {
            return false;
        }
        IndexDescriptor rebuilding = IndexDescriptorTransitions.transition(
                descriptor.withGeneration(nextGeneration, startedAt)
                        .withBuildSnapshotId(sourceSnapshot, startedAt),
                IndexState.BUILDING, startedAt);
        try {
            return refreshGeneration(
                    store, coordinator, descriptor, rebuilding, input, nativeArtifact, nativeAttempt);
        } catch (ScalarPublicationMetadataInvalidException invalid) {
            // No mappings or source pin have been copied for this attempt.
            // Park the known inconsistent prior generation before a full rebuild.
            if (!recordFailure(store, rebuilding, nativeAttempt, invalid)) return false;
            var full = new IndexRefreshInput(input.sourceSnapshot(), input.addedFiles(), input.removedFiles(), true);
            return isolate(store, descriptor, IndexConsistencyChecker.CURRENT_COVERAGE_MISMATCH)
                    .map(base -> refreshAdmitted(store, base, full)).orElse(false);
        } catch (ScalarIndexValueContractException unqualified) {
            // Exact selected schema proves this value contract is not supported;
            // no transient SQL/IO/authorization error may take this path.
            if (!recordFailure(store, rebuilding, nativeAttempt, unqualified)) {
                return false;
            }
            return isolate(store, descriptor, IndexSchemaRebuildPolicy.VALUE_CONTRACT_UNQUALIFIED).isPresent();
        } catch (org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException unqualified) {
            if (!recordFailure(store, rebuilding, nativeAttempt, unqualified)) return false;
            return isolate(store, descriptor, IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED).isPresent();
        } catch (RuntimeException failure) {
            recordFailure(store, rebuilding, nativeAttempt, failure);
            LOG.error("action=index_generation_refresh_failed indexId={} generation={} error={}",
                    descriptor.indexId(), nextGeneration, failure.getMessage(), failure);
            return false;
        }
    }

    private boolean refreshGeneration(
            IndexMetadataStore store,
            IndexBuildCoordinator coordinator,
            IndexDescriptor descriptor,
            IndexDescriptor rebuilding,
            IndexRefreshInput input,
            boolean nativeArtifact, String nativeAttempt) {
        if (nativeArtifact) {
            submitNativeGeneration(descriptor, rebuilding, nativeAttempt);
            LOG.info("action=native_index_generation_queued indexId={} generation={} snapshot={}",
                    descriptor.indexId(), rebuilding.generation(), input.sourceSnapshot());
            return true;
        }
        var accessors = IndexSourceAuthority.forDescriptor(
                store, deps.buildServices(), deps.connectorAccessorResolver(), rebuilding);
        var plan = ScalarGenerationRefreshPlan.select(store, descriptor, input, accessors);
        long reused = plan.reuse() ? store.copyIndexGenerationMappings(
                descriptor.indexId(), descriptor.generation(), rebuilding.generation(), plan.removedFiles()) : 0;
        long built = buildAddedFiles(store, coordinator, rebuilding,
                plan.buildFiles(), accessors, plan.target());
        if (Math.addExact(reused, built) != plan.expectedObjects()) {
            throw new IllegalStateException("Scalar replacement differs from its complete selected inventory");
        }
        if (store.findIndex(descriptor.indexId()).isEmpty()) {
            throw new IllegalStateException(
                    "Index disappeared during refresh: " + descriptor.indexId());
        }
        if (input.emptySource().isPresent()) {
            var selected = accessors.selectScalarSource(rebuilding);
            if (!IndexSourceSelection.sameSelection(plan.target().selection(), selected)
                    || !accessors.selectedScalarFiles(rebuilding.catalogName(), selected).isEmpty()) {
                throw new IllegalStateException("Selected empty source changed before publication");
            }
        }
        IndexGenerationPublisher.publish(store, rebuilding, plan.target(), accessors, plan.expectedObjects());
        LOG.info("action=index_generation_refreshed indexId={} generation={} "
                        + "reused={} built={} snapshot={}",
                descriptor.indexId(), rebuilding.generation(), reused, built,
                input.sourceSnapshot());
        return true;
    }

    private void submitNativeGeneration(IndexDescriptor previous, IndexDescriptor rebuilding, String nativeAttempt) {
        var service = deps.buildServices().aiNative();
        if (service == null) {
            throw new IllegalStateException("Native index maintenance has no durable build service");
        }
        service.submitReplacement(previous, rebuilding, nativeAttempt);
    }

    private long buildAddedFiles(
            IndexMetadataStore store,
            IndexBuildCoordinator coordinator,
            IndexDescriptor rebuilding,
            List<DataFileInfo> dataFiles,
            ConnectorAccessorResolver accessors,
            ScalarSelectedSource source) {
        if (dataFiles.isEmpty()) {
            IndexBuildResult pinned = coordinator.submitBuildTask(
                    rebuilding, List.of(), null, null, source.physicalOwner(), null).join();
            if (!pinned.isFullySuccessful()) {
                throw new IllegalStateException("Empty replacement could not pin its source snapshot");
            }
            return 0;
        }
        FileSystemAccessor fileSystem = accessors
                .resolve(rebuilding.catalogName());
        ColumnValueReader columnReader = accessors
                .resolveColumnValueReader(rebuilding.catalogName(), source.selection(), dataFiles);
        IndexBuildResult result = coordinator.submitBuildTask(
                rebuilding, dataFiles, fileSystem, columnReader, source.physicalOwner(),
                batch -> BuildMappingPersister.persist(
                        store, batch, rebuilding.generation(),
                        rebuilding.buildSnapshotId()))
                .join();
        if (!result.isFullySuccessful() || result.successCount() != dataFiles.size()) {
            throw new IllegalStateException(
                    "Incremental generation build was incomplete: " + result);
        }
        if (lifecycleMetrics != null) {
            lifecycleMetrics.recordCommitBuildTriggered();
        }
        return result.successCount();
    }

    private boolean isAlreadyPublished(
            IndexMetadataStore store, IndexDescriptor descriptor, String sourceSnapshot) {
        var active = store.findActiveIndexGeneration(descriptor.indexId()).orElse(null);
        if (active == null || active.generation() != descriptor.generation()
                || !active.sourceSnapshot().equals(sourceSnapshot)) {
            return false;
        }
        if (descriptor.indexType().requiresNativeArtifact()) return true;
        if (!active.format().isExactScalar(descriptor.indexType(), active.artifactType())) return false;
        var accessors = IndexSourceAuthority.forDescriptor(
                store, deps.buildServices(), deps.connectorAccessorResolver(), descriptor);
        var metadata = accessors.resolveSnapshotAwareMetadata(
                descriptor.catalogName(), descriptor.schemaName(), descriptor.tableName());
        return metadata != null
                && ScalarPublicationSource.retained(descriptor, active, accessors, metadata).isPresent();
    }

    private static boolean recordFailure(
            IndexMetadataStore store,
            IndexDescriptor rebuilding,
            String nativeAttempt,
            RuntimeException failure) {
        if (store.findIndex(rebuilding.indexId())
                .filter(current -> current.state() != IndexState.DROPPED)
                .isEmpty()) {
            return false;
        }
        String reason = failure.getMessage() == null
                ? "generation_refresh_failed" : failure.getMessage();
        boolean failed = nativeAttempt == null ? store.failIndexGeneration(
                rebuilding.indexId(), rebuilding.generation(), rebuilding.updatedAt(), Instant.now(), reason)
                : store.failNativeSubmissionAttempt(rebuilding.indexId(), rebuilding.generation(), nativeAttempt,
                        rebuilding.updatedAt(), Instant.now(), reason);
        if (!failed) {
            LOG.warn("action=index_generation_failure_fence_lost indexId={} generation={}",
                    rebuilding.indexId(), rebuilding.generation());
        }
        return failed;
    }

}
