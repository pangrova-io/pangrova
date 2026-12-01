package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinProvider;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.task.ConnectorMetadataCompilation;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.generation.api.job.SnapshotPinIntent;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;

import java.util.Objects;
import java.util.function.Function;

/** Validates durable Native index source pins before dispatch or publication. */
public final class ArtifactSnapshotPinValidator {
    private final GenerationJobStore store;
    private final CatalogRegistry catalogs;
    private final Function<ConnectorSession, SnapshotPinProvider> pinProviders;
    private final ConnectorMetadataCompilation sourceCompilation;

    /**
     * Creates a validator using the caller-owned metadata compilation lifetime.
     *
     * @param store durable artifact and pin authority
     * @param catalogs currently visible catalog deployments
     * @param pinProviders authorized physical pin resolution
     * @param sourceCompilation metadata compilation owner retained by the bootstrap
     */
    public ArtifactSnapshotPinValidator(
            GenerationJobStore store, CatalogRegistry catalogs,
            Function<ConnectorSession, SnapshotPinProvider> pinProviders,
            ConnectorMetadataCompilation sourceCompilation) {
        this.store = Objects.requireNonNull(store, "store");
        this.catalogs = Objects.requireNonNull(catalogs, "catalogs");
        this.pinProviders = Objects.requireNonNull(pinProviders, "pinProviders");
        this.sourceCompilation = Objects.requireNonNull(sourceCompilation, "sourceCompilation");
    }

    /** Revalidates the durable and connector pin before Native work can proceed. */
    public void validate(GenerationJob job) {
        if (isNativeIndex(job)) validateNative(job, false);
    }

    /** Observes the physical owner only through its original retained, authorized selection. */
    NativeSourceOwnerObservation retainedOwner(GenerationJob job) {
        if (!isNativeIndex(job)) return NativeSourceOwnerObservation.unavailable();
        try {
            return validateNative(job, true);
        } catch (SnapshotExpiredException | GenerationSourceUnqualifiedException unavailable) {
            return NativeSourceOwnerObservation.unavailable();
        }
    }

    private static boolean isNativeIndex(GenerationJob job) {
        return GenerationOutputTypeIds.VECTOR_INDEX.equals(job.artifactType())
                || GenerationOutputTypeIds.TEXT_INDEX.equals(job.artifactType());
    }

    private NativeSourceOwnerObservation validateNative(GenerationJob job, boolean observeOwner) {
        SnapshotPinIntent observed = store.findSnapshotPinForJob(job.tenantId(), job.jobId())
                .orElseThrow(() -> new SnapshotExpiredException(
                        job.sourceSnapshot(), "Artifact job has no durable snapshot pin"));
        requirePinned(job, observed);
        // Metadata revalidation reads the original retained subject's source.
        // Reauthorize the exact persisted scope before any connector read.
        var authorized = store.loadAuthorizedSnapshotPin(job.tenantId(), observed.pinOwner())
                .orElseThrow(() -> new SnapshotExpiredException(
                        job.sourceSnapshot(), "Artifact job snapshot pin no longer exists"));
        requirePinned(job, authorized);
        if (!observed.equals(authorized) || !authorized.sourceId().equals(job.sourceId())
                || !job.jobId().equals(authorized.jobId())) {
            throw unqualified("Native index snapshot pin does not prove this exact source reservation");
        }
        String expectedIdentity = job.dependencySet().selectedSourceIdentity(job.sourceId(), job.sourceSnapshot())
                .orElseThrow(() -> unqualified("Native index selected-source evidence is absent; rebuild required"));
        var resolved = DeferredIndexAuthorityResolver.resolveSubmission(authorized.authority());
        String fqn = String.join(".", resolved.table().catalog(), resolved.table().schema(), resolved.table().table());
        if (!job.tenantId().equals(resolved.tenantId()) || !job.sourceId().equals(fqn)) {
            throw unqualified("Native index source differs from the retained authorization scope");
        }
        var result = sourceCompilation.execute(resolved.session(), session -> {
            var scoped = new DeferredIndexAuthorityResolver.Resolved(resolved.tenantId(), resolved.table(), session);
            var deployment = RetainedCatalogDeployment.open(catalogs, scoped.table().catalog(), job.tenantId());
            if (!SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT.equals(authorized.sourceSnapshot())) {
                validatePhysicalPin(authorized, scoped);
            }
            deployment.verifyCurrent();
            var selected = verifySelectedSource(job, scoped, deployment, expectedIdentity, observeOwner);
            deployment.verifyCurrent();
            return selected;
        });
        if (observeOwner && !store.findSnapshotPinForJob(job.tenantId(), job.jobId())
                .filter(authorized::equals).isPresent()) {
            // Retired pins can be released while metadata is being observed.
            // No stale observation may grant a new automatic build.
            return NativeSourceOwnerObservation.unavailable();
        }
        return result;
    }

    private static void requirePinned(GenerationJob job, SnapshotPinIntent intent) {
        if (intent.state() != SnapshotPinState.PINNED
                || !intent.indexId().equals(job.artifactId())
                || !Integer.toString(intent.generation()).equals(job.stagingGeneration())
                || !intent.sourceSnapshot().equals(job.sourceSnapshot())) {
            throw new SnapshotExpiredException(
                    job.sourceSnapshot(), "Artifact job snapshot pin identity differs from its generation");
        }
    }

    private void validatePhysicalPin(SnapshotPinIntent intent, DeferredIndexAuthorityResolver.Resolved resolved) {
        SnapshotPinProvider provider = pinProviders.apply(resolved.session());
        if (provider == null) {
            throw new IllegalStateException("Authorized catalog does not support durable snapshot pinning");
        }
        provider.validateSnapshotPin(
                resolved.table().catalog(), resolved.table().schema(), resolved.table().table(),
                intent.sourceSnapshot(), new SnapshotPinOwner(
                        intent.indexId(), intent.generation(), intent.attemptId()));
    }

    private static NativeSourceOwnerObservation verifySelectedSource(
            GenerationJob job, DeferredIndexAuthorityResolver.Resolved resolved,
            RetainedCatalogDeployment deployment, String expectedIdentity, boolean observeOwner) {
        var metadata = deployment.queryCatalog(resolved.session()).metadata();
        try {
            var selected = NativeIndexBuildSource.select(
                    resolved.table(), job.sourceSnapshot(), resolved.session(), metadata);
            metadata.validateReadBinding(resolved.session(), selected);
            if (!expectedIdentity.equals(selected.sourceIdentity())) {
                if (observeOwner) return NativeSourceOwnerObservation.changed();
                throw unqualified(
                        "Native index selected source differs from its original incarnation; rebuild required");
            }
            return observeOwner ? NativeIndexBuildSource.physicalOwner(metadata, selected)
                    .map(owner -> NativeSourceOwnerObservation.qualified(owner, expectedIdentity))
                    .orElseGet(NativeSourceOwnerObservation::unavailable)
                    : NativeSourceOwnerObservation.unavailable();
        } catch (PangrovaException unavailable) {
            if (unavailable.getErrorCode() != PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR) {
                throw unavailable;
            }
            // EMPTY no longer empty, or the exact selection/schema cannot be
            // established, is not evidence that the old pin can be released.
            throw new GenerationSourceUnqualifiedException(
                    "Native index selected source cannot be revalidated; rebuild required", unavailable);
        }
    }

    private static GenerationSourceUnqualifiedException unqualified(String message) {
        return new GenerationSourceUnqualifiedException(message);
    }

}
