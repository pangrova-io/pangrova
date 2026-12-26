package org.pangrova.server.coordinator.bootstrap.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metastore.client.CatalogCellVerifier;
import org.pangrova.metastore.client.CoordinatorMembershipSession.CatalogPublication;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.VerifiedCoordinatorCatalogBaseline;
import org.pangrova.metastore.client.VerifiedCoordinatorCatalogInvalidation;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogRecord;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Materializes the immutable original catalog configurations of one verified
 * Meta baseline, then installs the complete exact roster into the local
 * catalog graph before Coordinator readiness is committed. No PostgreSQL
 * catalog fallback and no live catalog requery is performed.
 */
@Internal
public final class MetaCatalogBaselineInstaller implements CoordinatorCatalogSynchronizer.Installer {
    private final MetaCatalogDeploymentProjection projection;
    private final CatalogRegistry registry;
    private final TieredMetadataCache cache;
    private final ObjectLocation configuredLocation;
    private final ObjectStoreAccessorProvider accessorOwner;
    private final ObjectStoreAccessor accessor;

    /** Binds the local registry and cache to the configured catalog projection and object reader. */
    public MetaCatalogBaselineInstaller(MetaCatalogDeploymentProjection projection, CatalogRegistry registry,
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
    public CatalogPublication install(VerifiedCoordinatorCatalogBaseline baseline,
            CatalogConfigProviderPolicy policy, int maximumCatalogs) {
        var descriptors = load(baseline.records(), baseline.workflowDeadline(), policy);
        baseline.requireLive();
        var publication = projection.prepare(descriptors, maximumCatalogs);
        baseline.requireLive();
        registry.reconcileVerifiedRoster(descriptors, maximumCatalogs, cache);
        baseline.requireLive();
        return publication;
    }

    @Override
    public CatalogPublication installChanges(VerifiedCoordinatorCatalogInvalidation interval,
            CatalogConfigProviderPolicy policy, int maximumCatalogs) {
        var changes = load(interval.affectedCatalogs(), interval.workflowDeadline(), policy);
        interval.requireLive();
        var publication = projection.prepareChanges(changes, maximumCatalogs);
        interval.requireLive();
        registry.reconcileVerifiedChanges(changes, maximumCatalogs, cache);
        interval.requireLive();
        return publication;
    }

    private List<CatalogDescriptor> load(List<CoordinatorCatalogRecord> records, MetaCallDeadline workflow,
            CatalogConfigProviderPolicy policy) {
        workflow.requireLive();
        Objects.requireNonNull(policy, "policy");
        if (configuredLocation != null) {
            var local = CatalogConfigProviderPolicy.fromConfiguredLocation(configuredLocation);
            if (policy.provider() != local.provider() || !policy.keyPrefix().equals(local.keyPrefix())
                    || !Sha256Digests.equalSha256(policy.scopeSha256(), local.scopeSha256())) {
                throw new IllegalStateException("Configured catalog config route differs from current Meta policy");
            }
        }
        List<CatalogDescriptor> descriptors = new ArrayList<>(records.size());
        ScheduledExecutorService cancellation =
                ManagedExecutorFactory.newSingleThreadScheduledExecutor("coordinator-meta-catalog");
        try {
            for (var record : records) {
                workflow.requireLive();
                var verified = CatalogCellVerifier.verify(record);
                descriptors.add(materialize(verified, workflow, cancellation));
            }
        } finally {
            cancellation.shutdownNow();
        }
        return descriptors;
    }

    private CatalogDescriptor materialize(CatalogCellVerifier.VerifiedCurrentCatalog verified,
            MetaCallDeadline workflow, ScheduledExecutorService cancellation) {
        if (configuredLocation == null || accessorOwner == null || accessor == null) {
            throw new IllegalStateException(
                    "Verified catalog baseline requires an operator-provisioned Meta catalog config provider route");
        }
        var revision = verified.config().revision();
        var relativePath = configuredLocation.requireRevisionPath(accessor.storageType(), revision);
        if (!relativePath.equals(CatalogConfigProviderPolicy.relativePath(verified.name(), verified.incarnation(),
                verified.descriptorRevision(), verified.config().contentSha256()))) {
            throw new IllegalStateException("Catalog config key differs from the exact verified descriptor");
        }
        if (accessor.storageType() != configuredLocation.profile().type()
                || !accessor.supportsExactVersionReads()) {
            throw new IllegalStateException("Catalog config provider does not support exact versioned reads");
        }
        try {
            var descriptor = CatalogDescriptorMaterializer.load(verified, accessor, configuredLocation,
                    workflow, cancellation, ignored -> { }, workflow::requireLive);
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
