package org.pangrova.metadata.catalog.registry;

import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorMetadataLease;
import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.cache.MetadataCache;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.metadata.api.catalog.FederationHandleFactory;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.exception.CatalogProviderNotFoundException;
import org.pangrova.metadata.catalog.handle.internal.InternalCatalogHandle;
import org.pangrova.metadata.catalog.registry.CatalogRegistry.QueryCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Local handle graph only. No table storage, catalog repository, or authority to publish. */
abstract class LocalCatalogHandles implements VerifiedCatalogRoster {
    private static final Logger LOG = LoggerFactory.getLogger(LocalCatalogHandles.class);
    // GuardedBy("this") for compound operations; ConcurrentHashMap for safe concurrent reads
    final Map<String, CatalogHandle> catalogs = new ConcurrentHashMap<>();
    // Unresolved immutable private declarations only; no materialized secret, handle or authoritative inventory.
    final Map<String, CatalogDescriptor> privateMetadata =
            new ConcurrentHashMap<>();
    // Names currently being registered -- guards the window between check and loadCatalog
    final java.util.Set<String> registering = ConcurrentHashMap.newKeySet();
    // A querying authority can retain metadata from this particular handle after a revision change.
    final Map<CatalogHandle, Integer> queryLeases = new IdentityHashMap<>();
    // Obsolete handles still borrowed by queries. Unleased handles transfer to the retirement queue.
    final Set<CatalogHandle> retired = java.util.Collections.newSetFromMap(new IdentityHashMap<>());
    final CatalogRetirementQueue retirements = new CatalogRetirementQueue();
    final ConnectorHandleFactory connectorHandleFactory;
    final FederationHandleFactory federationHandleFactory;

    LocalCatalogHandles(ConnectorHandleFactory connectors, FederationHandleFactory federations) {
        connectorHandleFactory = connectors;
        federationHandleFactory = federations;
    }

    /** Borrow the actual handle from this same install, never a second registry or a database read-through. */
    @Override
    public final ConnectorMetadata borrowVerifiedMetadata(CatalogDescriptor selected, ConnectorSession session) {
        String tenant = session.getProperties().get("tenant_id");
        if (tenant == null || tenant.isBlank() || (!selected.allowedTenants().isEmpty()
                && !selected.allowedTenants().contains(tenant))) {
            throw new SecurityException("Selected catalog does not cover the authenticated tenant");
        }
        var scope = ConnectorMetadataScope.require(session.getQueryAuthority().orElseThrow(
                () -> new SecurityException("A real query-scoped catalog lease is required")));
        if (scope.isClosed()) throw new SecurityException("Selected query lease is closed");
        synchronized (this) {
            requireExactHandle(selected);
        }
        var lease = borrowForQuery(selected.name(), session, () -> {
            synchronized (this) {
                var handle = requireExactHandle(selected);
                queryLeases.merge(handle, 1, Math::addExact);
                return handle;
            }
        });
        synchronized (this) {
            if (requireExactHandle(selected) != lease.handle() || scope.isClosed()) {
                throw new SecurityException("Query lease belongs to a different selected catalog");
            }
        }
        return lease.metadata();
    }

    private CatalogHandle requireExactHandle(CatalogDescriptor selected) {
        requireInstallable();
        var handle = catalogs.get(selected.name());
        if (selected.deploymentUse() != CatalogDeploymentUse.SERVING
                || selected.state() != CatalogState.ACTIVE || handle == null
                || handle.getState() != CatalogState.ACTIVE || !selected.equals(handle.getDescriptor())) {
            throw new SecurityException("No exact selected serving catalog handle");
        }
        return handle;
    }

    final QueryCatalog borrowForQuery(String name, ConnectorSession session,
            java.util.function.Supplier<CatalogHandle> retain) {
        var scope = ConnectorMetadataScope.require(session.getQueryAuthority().orElseThrow());
        var retained = scope.acquireMetadata(name, () -> {
            var handle = retain.get();
            try {
                return new CatalogLease(this, new QueryCatalog(handle,
                        java.util.Objects.requireNonNull(handle.getMetadata(session), "catalog metadata")));
            } catch (RuntimeException | Error failure) {
                try {
                    releaseLocalQueryHandle(handle);
                } catch (RuntimeException | Error cleanup) {
                    if (cleanup != failure) failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        });
        if (!(retained instanceof CatalogLease lease) || lease.owner != this) {
            throw new IllegalStateException("Query metadata has a different catalog owner: " + name);
        }
        return lease.catalog;
    }

    private record CatalogLease(LocalCatalogHandles owner, QueryCatalog catalog) implements ConnectorMetadataLease {
        @Override public ConnectorMetadata metadata() { return catalog.metadata(); }
        @Override public void release() { owner.releaseLocalQueryHandle(catalog.handle()); }
    }

    /** Releases one query's reference; the last borrower transfers an obsolete handle to retirement. */
    final void releaseLocalQueryHandle(CatalogHandle handle) {
        synchronized (this) {
            Integer count = queryLeases.get(handle);
            if (count == null) throw new IllegalStateException("Catalog handle has no query lease");
            if (count > 1) {
                queryLeases.put(handle, count - 1);
                return;
            }
            queryLeases.remove(handle);
            if (!retired.remove(handle)) return;
            retirements.enqueue(handle);
        }
        // The query no longer owns this handle, even if the provider close needs a retry.
        retirements.tryClose(handle);
    }

    void requireInstallable() { }
    void onHandleOpening(CatalogHandle handle) { }
    void onHandleRetired(CatalogHandle handle) { }

    /** Transfers an evicted handle exactly once, preserving existing query leases. */
    final synchronized void markRetired(CatalogHandle handle) {
        onHandleRetired(handle);
        if (queryLeases.containsKey(handle)) {
            retired.add(handle);
        } else {
            retirements.enqueue(handle);
        }
    }

    /**
     * Installs the complete fixed descriptor roster already verified by the
     * selected Meta baseline transport. This is local handle/cache convergence,
     * not a durable catalog mutation or readiness receipt. The caller must
     * keep query admission closed and submit the original exact baseline proof
     * only after this complete local installation succeeds.
     */
    @Override
    public DivergenceReport reconcileVerifiedRoster(List<CatalogDescriptor> verifiedDescriptors,
            int maximumCatalogs, MetadataCache cache) {
        return reconcileVerifiedCatalogs(verifiedDescriptors, maximumCatalogs, cache, true);
    }

    /** Exact affected Current cells from the same pinned journal interval. Unlisted names are
     * not evidence of deletion; an absent affected row requires a full authoritative resync.
     */
    @Override
    public DivergenceReport reconcileVerifiedChanges(List<CatalogDescriptor> verifiedDescriptors,
            int maximumCatalogs, MetadataCache cache) {
        return reconcileVerifiedCatalogs(verifiedDescriptors, maximumCatalogs, cache, false);
    }

    private DivergenceReport reconcileVerifiedCatalogs(List<CatalogDescriptor> verifiedDescriptors,
            int maximumCatalogs, MetadataCache cache, boolean completeRoster) {
        java.util.Objects.requireNonNull(cache, "metadata cache");
        var descriptors = List.copyOf(verifiedDescriptors);
        if (maximumCatalogs <= 0 || descriptors.size() > maximumCatalogs) {
            throw new IllegalArgumentException("Verified catalog baseline exceeds its committed bound");
        }
        Map<String, CatalogDescriptor> selected = new java.util.TreeMap<>();
        for (var descriptor : descriptors) {
            if (selected.putIfAbsent(descriptor.name(), descriptor) != null) {
                throw new IllegalArgumentException("Duplicate exact catalog baseline name");
            }
        }
        // Keep the original cache -> registry lock ordering. A concurrent
        // local publication during baseline install never yields success.
        final Map<String, CatalogHandle> oldServing;
        final Map<String, ?> oldPrivate;
        synchronized (this) {
            requireInstallable();
            if (!registering.isEmpty()) throw new IllegalStateException("Local catalog publication in progress");
            if (!completeRoster) requireProjectedSize(selected.keySet(), maximumCatalogs);
            oldServing = Map.copyOf(catalogs);
            oldPrivate = Map.copyOf(privateMetadata);
            requireSameImmutableDefinitions(selected);
        }
        Set<String> affected = new java.util.TreeSet<>(selected.keySet());
        if (completeRoster) {
            affected.addAll(oldServing.keySet());
            affected.addAll(oldPrivate.keySet());
        }
        affected.forEach(cache::invalidateCatalog);

        retirements.retryPending();
        List<String> loaded = new ArrayList<>();
        List<String> removed = new ArrayList<>();
        List<String> loadFailed = new ArrayList<>();
        List<CatalogHandle> replaced = new ArrayList<>();
        try {
            synchronized (this) {
                requireInstallable();
                if (!registering.isEmpty() || !oldServing.equals(catalogs) || !oldPrivate.equals(privateMetadata)) {
                    throw new IllegalStateException("Local catalog roster changed during fixed baseline installation");
                }
                // Reuse the original exact local loading/retirement path;
                // never requery the live repository after the verified cut.
                Set<String> priorNames = new HashSet<>(oldServing.keySet());
                priorNames.addAll(oldPrivate.keySet());
                loadChangedCatalogs(selected, loaded, loadFailed, replaced);
                if (completeRoster) {
                    removeObsoleteCatalogs(selected.keySet(), priorNames, removed, replaced);
                }
                requireVerifiedLocalRoster(selected, loadFailed, completeRoster);
            }
        } finally {
            replaced.forEach(retirements::tryClose);
        }
        return new DivergenceReport(loaded, removed, loadFailed);
    }

    /** Count all retained declarations, including nonserving and private; a delta never removes an unlisted name. */
    private void requireProjectedSize(Set<String> changed, int maximumCatalogs) {
        long projected = (long) catalogs.size() + privateMetadata.size();
        for (var name : changed) {
            if (!catalogs.containsKey(name) && !privateMetadata.containsKey(name)) projected++;
        }
        if (projected > maximumCatalogs) {
            throw new IllegalArgumentException("Cumulative local catalog roster exceeds its committed bound");
        }
    }

    private void requireSameImmutableDefinitions(Map<String, CatalogDescriptor> selected) {
        for (var descriptor : selected.values()) {
            var priorPrivate = privateMetadata.get(descriptor.name());
            if (priorPrivate != null && descriptor.identity().equals(priorPrivate.identity())
                    && !descriptor.equals(priorPrivate)) {
                throw new IllegalStateException("Private catalog changed without a new selected revision");
            }
            var local = catalogs.get(descriptor.name());
            if (local != null && descriptor.identity().equals(local.getDescriptor().identity())
                    && !descriptor.equals(local.getDescriptor())) {
                throw new IllegalStateException("Local immutable catalog definition differs from verified baseline");
            }
        }
    }

    private void requireVerifiedLocalRoster(Map<String, CatalogDescriptor> selected, List<String> loadFailed,
            boolean completeRoster) {
        Set<String> installed = new HashSet<>(catalogs.keySet());
        if (privateMetadata.keySet().stream().anyMatch(installed::contains)) {
            throw new IllegalStateException("Catalog baseline has conflicting local handle roles");
        }
        installed.addAll(privateMetadata.keySet());
        if (!loadFailed.isEmpty() || (completeRoster ? !installed.equals(selected.keySet())
                : !installed.containsAll(selected.keySet()))) {
            throw new IllegalStateException("Verified catalog baseline did not install every exact catalog");
        }
        for (var descriptor : selected.values()) {
            if (!isCurrentLocallyVerified(descriptor, catalogs.get(descriptor.name()))) {
                throw new IllegalStateException("Verified catalog baseline has an inexact local deployment");
            }
        }
        requireSameImmutableDefinitions(selected);
    }

    /** Refreshes handles whose local incarnation or revision differs from current storage. */
    final void loadChangedCatalogs(Map<String, CatalogDescriptor> descriptors,
            List<String> loaded, List<String> loadFailed, List<CatalogHandle> replaced) {
        for (CatalogDescriptor descriptor : descriptors.values()) {
            String name = descriptor.name();
            CatalogHandle current = catalogs.get(name);
            if (registering.contains(name) || isCurrentLocallyVerified(descriptor, current)) {
                continue;
            }
            // Evict an obsolete handle even if creating its replacement fails.
            try {
                privateMetadata.remove(name);
                if (current != null) {
                    catalogs.remove(name);
                    markRetired(current);
                    replaced.add(current);
                }
                loadCatalog(descriptor);
                loaded.add(name);
                LOG.info("event=catalog_reconcile_loaded catalog={}", name);
            } catch (Exception e) {
                loadFailed.add(name);
                LOG.warn("event=catalog_reconcile_load_failed catalog={} error={}", name, e.getMessage(), e);
            }
        }
    }

    private boolean isCurrentLocallyVerified(CatalogDescriptor descriptor, CatalogHandle serving) {
        if (descriptor.deploymentUse() == CatalogDeploymentUse.PRIVATE_RETAINED_METADATA) {
            return serving == null && descriptor.equals(privateMetadata.get(descriptor.name()));
        }
        return serving != null && serving.getDescriptor().identity().equals(descriptor.identity());
    }

    /** Removes catalogs present locally but missing from the store. */
    final void removeObsoleteCatalogs(Set<String> storeNames, Set<String> localNames,
                                        List<String> removed, List<CatalogHandle> replaced) {
        for (String localName : localNames) {
            if (!storeNames.contains(localName)) {
                CatalogHandle handle = catalogs.remove(localName);
                boolean privateRemoved = privateMetadata.remove(localName) != null;
                if (handle != null) {
                    markRetired(handle);
                    replaced.add(handle);
                }
                if (privateRemoved || handle != null) {
                    removed.add(localName);
                    LOG.info("event=catalog_reconcile_removed catalog={}", localName);
                }
            }
        }
    }

    final void loadCatalog(CatalogDescriptor descriptor) {
        if (descriptor.deploymentUse() == CatalogDeploymentUse.PRIVATE_RETAINED_METADATA) {
            if (connectorHandleFactory == null) {
                throw new CatalogProviderNotFoundException(
                        "No private metadata authority for '" + descriptor.name() + "'");
            }
            connectorHandleFactory.verifyPrivateMetadata(descriptor);
            privateMetadata.put(descriptor.name(), descriptor);
            return;
        }
        // A subscription installed between opening and publishing must see this handle.
        synchronized (this) {
            CatalogHandle handle = createHandle(descriptor);
            catalogs.put(descriptor.name(), handle);
        }
    }

    final synchronized CatalogHandle createHandle(CatalogDescriptor descriptor) {
        if (descriptor.deploymentUse() != CatalogDeploymentUse.SERVING) {
            throw new IllegalArgumentException("A private metadata declaration has no serving handle");
        }
        var handle = switch (descriptor.type()) {
            case INTERNAL -> new InternalCatalogHandle(descriptor);
            case CONNECTOR -> createConnectorHandle(descriptor);
            case FEDERATION -> createFederationHandle(descriptor);
        };
        try {
            onHandleOpening(handle);
            return handle;
        } catch (RuntimeException | Error failure) {
            abandonHandle(handle, failure);
            throw failure;
        }
    }

    final void abandonHandle(CatalogHandle handle, Throwable failure) {
        markRetired(handle);
        try {
            RuntimeException cleanup = retirements.tryClose(handle);
            if (cleanup != null && cleanup != failure) failure.addSuppressed(cleanup);
        } catch (Error cleanup) {
            if (cleanup != failure) failure.addSuppressed(cleanup);
        }
    }

    private CatalogHandle createConnectorHandle(CatalogDescriptor descriptor) {
        if (connectorHandleFactory == null) {
            throw new CatalogProviderNotFoundException(
                    "No connector handle factory configured for '" + descriptor.name() + "'");
        }
        return connectorHandleFactory.create(descriptor);
    }

    private CatalogHandle createFederationHandle(CatalogDescriptor descriptor) {
        if (federationHandleFactory == null) {
            throw new CatalogProviderNotFoundException(
                    "No federation handle factory configured for '" + descriptor.name() + "'");
        }
        return federationHandleFactory.create(descriptor);
    }
}
