package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metastore.client.CatalogCellVerifier;
import org.pangrova.metastore.client.VerifiedCoordinatorCatalogBaseline;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Materializes the immutable original catalog configurations of one verified
 * Meta baseline, then installs the complete exact roster into the local
 * catalog graph before Coordinator readiness is committed. No PostgreSQL
 * catalog fallback and no live catalog requery is performed.
 */
final class MetaCatalogBaselineInstaller implements CoordinatorMetaRuntime.CatalogBaselineInstaller {
    private final MetaCatalogDeploymentProjection projection;
    private final CatalogRegistry registry;
    private final TieredMetadataCache cache;
    private final ObjectLocation configuredLocation;
    private final ObjectStoreAccessorProvider accessorOwner;
    private final ObjectStoreAccessor accessor;

    MetaCatalogBaselineInstaller(MetaCatalogDeploymentProjection projection, CatalogRegistry registry,
            TieredMetadataCache cache, ObjectLocation configuredLocation,
            ObjectStoreAccessorProvider accessorOwner) {
        this.projection = Objects.requireNonNull(projection, "projection");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.cache = Objects.requireNonNull(cache, "cache");
        this.configuredLocation = configuredLocation;
        this.accessorOwner = accessorOwner;
        this.accessor = accessorOwner == null ? null : accessorOwner.accessor(configuredLocation.profile());
    }

    @Override
    public void install(VerifiedCoordinatorCatalogBaseline baseline, int maximumCatalogs) {
        Objects.requireNonNull(baseline, "baseline");
        baseline.requireLive();
        List<CatalogDescriptor> descriptors = new ArrayList<>(baseline.records().size());
        ScheduledExecutorService cancellation = Executors.newSingleThreadScheduledExecutor(
                runnable -> {
                    var thread = new Thread(runnable, "coordinator-meta-catalog-baseline");
                    thread.setDaemon(true);
                    return thread;
                });
        try {
            for (var record : baseline.records()) {
                baseline.requireLive();
                var verified = CatalogCellVerifier.verify(record);
                descriptors.add(materialize(verified, baseline, cancellation));
            }
        } finally {
            cancellation.shutdownNow();
        }
        baseline.requireLive();
        registry.reconcileVerifiedRoster(descriptors, maximumCatalogs, cache);
        baseline.requireLive();
        projection.install(descriptors, maximumCatalogs);
        baseline.requireLive();
    }

    private CatalogDescriptor materialize(CatalogCellVerifier.VerifiedCurrentCatalog verified,
            VerifiedCoordinatorCatalogBaseline baseline, ScheduledExecutorService cancellation) {
        if (configuredLocation == null || accessorOwner == null || accessor == null) {
            throw new IllegalStateException(
                    "Verified catalog baseline requires an operator-provisioned Meta catalog config provider route");
        }
        var revision = verified.config().revision();
        var relativePath = configuredLocation.requireRevisionPath(accessor.storageType(), revision);
        if (accessor.storageType() != configuredLocation.profile().type()
                || !accessor.supportsExactVersionReads()) {
            throw new IllegalStateException("Catalog config provider does not support exact versioned reads");
        }
        try {
            var descriptor = CatalogDescriptorMaterializer.load(verified, accessor, configuredLocation,
                    baseline.workflowDeadline(), cancellation, ignored -> { }, baseline::requireLive);
            if (!descriptor.name().equals(verified.name())
                    || !descriptor.incarnationId().equals(verified.incarnation())
                    || descriptor.revision() != verified.descriptorRevision()
                    || !configuredLocation.requireRevisionPath(accessor.storageType(), revision)
                            .equals(relativePath)) {
                throw new IOException("Materialized catalog descriptor changed the exact verified identity");
            }
            return descriptor;
        } catch (IOException | RuntimeException failure) {
            throw new IllegalStateException(
                    "Verified catalog baseline could not install exact catalog " + verified.name(), failure);
        }
    }
}
