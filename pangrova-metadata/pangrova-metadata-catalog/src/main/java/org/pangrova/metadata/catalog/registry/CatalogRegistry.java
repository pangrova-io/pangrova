package org.pangrova.metadata.catalog.registry;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.metadata.api.exception.CatalogAccessDeniedException;
import org.pangrova.metadata.api.resolution.CatalogPropertyMutation;
import org.pangrova.connector.api.index.CommitListener;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.table.api.ownership.TableReadAuthority;
import org.pangrova.connector.api.metadata.ConnectorMetadataLease;
import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogReadAccess;
import org.pangrova.metadata.api.cache.MetadataCache;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.metadata.api.event.MetadataEvent;
import org.pangrova.metadata.event.MetadataEventDispatcher;
import org.pangrova.metadata.api.exception.CatalogNotFoundException;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metadata.api.exception.CatalogProviderNotFoundException;
import org.pangrova.table.api.identity.CatalogDeploymentIdentity;
import org.pangrova.persistence.table.api.provider.TableStores;
import org.pangrova.table.maintenance.TableControlMaintenanceService;
import org.pangrova.table.policy.TablePolicyAssignmentService;
import org.pangrova.table.ownership.TableControlService;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.api.ownership.TableReadOwnerStore;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.table.statistics.TableControlStatisticsService;
import org.pangrova.table.api.statistics.TableStatisticsSnapshotStore;
import org.pangrova.metadata.api.exception.CatalogSuspendedException;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.metadata.api.catalog.FederationHandleFactory;
import org.pangrova.metadata.catalog.handle.internal.InternalCatalogHandle;

/**
 * Central registry for catalog lifecycle: register, unregister, lookup, health monitoring.
 *
 * <p>Catalog membership and query lease counts are guarded by the registry lock.
 * The retirement queue independently owns eligible obsolete handles. Its provider
 * close attempts for acknowledged DDL and last-query release run outside that lock.
 * The underlying {@link ConcurrentHashMap} provides concurrent membership reads for
 * {@link #getCatalog} and {@link #listCatalogNames}.</p>
 *
 * <p>All dependencies are injected via the constructor. Optional factories may be null
 * when the corresponding catalog type is not supported in the deployment.</p>
 */
@ThreadSafe
public class CatalogRegistry implements CatalogReadAccess {

    private static final Logger LOG = LoggerFactory.getLogger(CatalogRegistry.class);

    // GuardedBy("this") for compound operations; ConcurrentHashMap for safe concurrent reads
    private final Map<String, CatalogHandle> catalogs = new ConcurrentHashMap<>();
    // Only locally verified revision identities; never a serving handle or another durable authority.
    private final Map<String, org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity> privateMetadata =
            new ConcurrentHashMap<>();
    // Names currently being registered -- guards the window between check and loadCatalog
    private final java.util.Set<String> registering = ConcurrentHashMap.newKeySet();
    // A querying authority can retain metadata from this particular handle after a revision change.
    private final Map<CatalogHandle, Integer> queryLeases = new IdentityHashMap<>();
    private CommitSubscription commitSubscription;
    // Obsolete handles still borrowed by queries. Unleased handles transfer to the retirement queue.
    private final Set<CatalogHandle> retired = java.util.Collections.newSetFromMap(new IdentityHashMap<>());
    private final CatalogRetirementQueue retirements = new CatalogRetirementQueue();
    private final CatalogDeploymentRepository store;
    private final CatalogDeploymentResolver catalogIdentities;
    private final CatalogHealthMonitor healthMonitor;
    private final ConnectorHandleFactory connectorHandleFactory;
    private final FederationHandleFactory federationHandleFactory;
    private final MetadataEventDispatcher eventDispatcher;
    // Ownership and write admission share this authority with DDL and resolution.
    private final TableControlService tableControl;
    private final Supplier<TablePolicyAssignmentService> governance;
    private final TableControlMaintenanceService tableMaintenance;
    // ANALYZE results bound to a controlled table's stable ID and version token.
    private final TableControlStatisticsService tableStatistics;

    /**
     * Creates a CatalogRegistry with all dependencies injected.
     *
     * @param stores                   selected table storage authority
     * @param store                    persistent catalog descriptor store (required)
     * @param connectorHandleFactory   factory for CONNECTOR-type catalogs, or null if unsupported
     * @param federationHandleFactory  factory for FEDERATION-type catalogs, or null if unsupported
     * @param eventDispatcher          event dispatcher for catalog lifecycle events, or null to skip events
     */
    public CatalogRegistry(
            TableStores stores,
            CatalogDeploymentRepository store,
            ConnectorHandleFactory connectorHandleFactory,
            FederationHandleFactory federationHandleFactory,
            MetadataEventDispatcher eventDispatcher) {
        this.store = store;
        var identities = new CatalogDeploymentResolver(store, catalogs);
        this.catalogIdentities = identities;
        this.connectorHandleFactory = connectorHandleFactory;
        this.federationHandleFactory = federationHandleFactory;
        this.eventDispatcher = eventDispatcher;
        this.healthMonitor = new CatalogHealthMonitor(catalogs);
        var joinedOwners = stores.control() instanceof TableReadOwnerStore joined ? joined : null;
        this.tableControl = new TableControlService(
                stores.control(),
                catalogIdentities,
                org.pangrova.table.config.TableControlSettings.fromSystemProperties(),
                java.time.Clock.systemUTC(),
                joinedOwners == null ? null : table -> identities.observeReadOwner(joinedOwners, table),
                joinedOwners == null ? null : expected -> identities.matchesReadOwner(joinedOwners, expected));
        var statisticsSnapshots = stores.statistics() instanceof TableStatisticsSnapshotStore joined ? joined : null;
        this.tableStatistics = new TableControlStatisticsService(this.tableControl, stores.statistics(),
                java.time.Clock.systemUTC(), statisticsSnapshots == null ? null
                        : owners -> identities.observePlanningStatistics(statisticsSnapshots, owners));
        var policyRepository = stores.governance();
        this.governance = () -> new TablePolicyAssignmentService(tableControl, policyRepository);
        this.tableMaintenance = new TableControlMaintenanceService(stores.maintenance());
    }

    /**
     * Convenience constructor for minimal setups (e.g. tests) that only need
     * INTERNAL catalogs and no event dispatching.
     *
     * @param store persistent catalog descriptor store
     */
    public CatalogRegistry(TableStores stores, CatalogDeploymentRepository store) {
        this(stores, store, null, null, null);
    }

    /** Hydrates the durable catalog declarations and starts local lifecycle maintenance. */
    public void initialize() {
        store.listAllCatalogDescriptors().forEach(this::loadCatalog);
        healthMonitor.start();
        healthMonitor.scheduleRetirementRetries(retirements::retryPending);
        LOG.info("CatalogRegistry initialized, catalogCount={}", catalogs.size());
    }

    /**
     * Registers a catalog. The check-then-act on the map is synchronized;
     * I/O (persist + load) runs outside the lock to avoid blocking concurrent reads.
     */
    public void register(CatalogDescriptor descriptor) {
        if (descriptor.deploymentUse() != CatalogDeploymentUse.SERVING) {
            throw new IllegalArgumentException("Ordinary catalog registration requires a serving declaration");
        }
        synchronized (this) {
            if (catalogs.containsKey(descriptor.name()) || privateMetadata.containsKey(descriptor.name())
                    || !registering.add(descriptor.name())) {
                throw new org.pangrova.metadata.api.exception.CatalogAlreadyExistsException(
                        "Catalog already exists or is being registered: " + descriptor.name());
            }
        }
        try {
            descriptor = sealForPublication(descriptor);
            store.saveCatalogDescriptor(descriptor);
            try {
                loadCatalog(descriptor);
            } catch (RuntimeException e) {
                // The save was acknowledged. A later deployment must survive failed handle creation.
                tryDeleteDescriptor(descriptor, e);
                throw e;
            }
        } finally {
            registering.remove(descriptor.name());
        }
        dispatchEvent(new MetadataEvent.CatalogCreatedEvent(descriptor));
        LOG.info("Registered catalog, catalog={}", descriptor.name());
    }

    /** Resolves current durable deployment under its tenant admission policy. */
    public CatalogDescriptor requireVisibleDescriptor(String name, String tenant) {
        var descriptor = requireTenantDescriptor(name, tenant);
        if (descriptor.deploymentUse() != CatalogDeploymentUse.SERVING) {
            throw new CatalogNotFoundException("Catalog '" + name + "' not found");
        }
        return descriptor;
    }

    @Override
    public java.util.Optional<org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot> externalIcebergHint(
            org.pangrova.connector.api.metadata.table.QualifiedTableName key,
            org.pangrova.connector.api.session.ConnectorSession session,
            org.pangrova.connector.api.metadata.ConnectorReadDiscovery.SelectCheck check) {
        if (connectorHandleFactory == null) return java.util.Optional.empty();
        var descriptor = requireVisibleDescriptor(key.catalog(), session.getProperties().get("tenant_id"));
        return connectorHandleFactory.externalIcebergReadDiscovery(descriptor).flatMap(discovery -> discovery.find(
                session, new org.pangrova.connector.api.metadata.table.SchemaTableName(key.schema(), key.table()),
                check));
    }

    @Override
    public java.util.Optional<org.pangrova.connector.api.metadata.table.ConnectorReadSelection>
            externalRegistrationDeclaration(org.pangrova.connector.api.metadata.table.QualifiedTableName key,
            org.pangrova.connector.api.session.ConnectorSession session,
            org.pangrova.connector.api.metadata.ConnectorReadDiscovery.SelectCheck check) {
        if (connectorHandleFactory == null) return java.util.Optional.empty();
        var descriptor = requireVisibleDescriptor(key.catalog(), session.getProperties().get("tenant_id"));
        return connectorHandleFactory.externalRegistrationReadDiscovery(descriptor).flatMap(discovery ->
                discovery.declaration(session,
                        new org.pangrova.connector.api.metadata.table.SchemaTableName(
                                key.schema(), key.table()), check));
    }

    @Override
    public org.pangrova.connector.api.metadata.table.ConnectorReadSelection bindExternalIcebergDeclaration(
            org.pangrova.connector.api.metadata.table.QualifiedTableName key,
            org.pangrova.connector.api.session.ConnectorSession session,
            org.pangrova.connector.api.metadata.ConnectorReadDiscovery.SelectCheck check,
            org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot selected) {
        var descriptor = requireVisibleDescriptor(key.catalog(), session.getProperties().get("tenant_id"));
        if (connectorHandleFactory == null) {
            throw new IllegalStateException("External Iceberg requires its qualified original planning route");
        }
        var discovery = connectorHandleFactory.externalIcebergReadDiscovery(descriptor).orElseThrow(
                () -> new IllegalStateException("Selected Iceberg catalog no longer exposes its original role"));
        return discovery.bindDeclaration(session,
                new org.pangrova.connector.api.metadata.table.SchemaTableName(key.schema(), key.table()),
                check, selected);
    }

    /** Plan the protected original registration without acquiring a mutable serving catalog. */
    @Internal
    public java.util.List<org.pangrova.connector.api.metadata.ConnectorSplit> planExternalIcebergRead(
            org.pangrova.connector.api.metadata.table.QualifiedTableName key,
            org.pangrova.connector.api.session.ConnectorSession session,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection,
            org.pangrova.connector.api.metadata.SplitPlanningBudget budget) {
        var owner = org.pangrova.connector.api.metadata.ConnectorMetadataScope.require(
                session.getQueryAuthority().orElseThrow());
        org.pangrova.connector.api.metadata.ConnectorReadDiscovery.SelectCheck check = (caller, table) -> {
            if (!key.equals(table)) throw new SecurityException("External read table changed during planning");
            owner.requireProtectedExternalRead(caller, table, selection);
        };
        check.require(session, key);
        var descriptor = requireVisibleDescriptor(key.catalog(), session.getProperties().get("tenant_id"));
        if (connectorHandleFactory == null) throw new IllegalStateException("Missing external Iceberg planner");
        var table = new org.pangrova.connector.api.metadata.table.SchemaTableName(key.schema(), key.table());
        var plan = org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery.isExternalRead(selection)
                ? connectorHandleFactory.externalRegistrationReadDiscovery(descriptor).orElseThrow(
                        () -> new IllegalStateException("Selected external registration role is unavailable"))
                        .plan(session, table, check, selection, budget)
                : connectorHandleFactory.externalIcebergReadDiscovery(descriptor).orElseThrow(
                        () -> new IllegalStateException("Selected Iceberg catalog no longer exposes its original role"))
                        .plan(session, table, check, selection, budget);
        check.require(session, key);
        var actual = plan.selection();
        if (!selection.sourceIdentity().equals(actual.sourceIdentity())
                || !selection.snapshotId().equals(actual.snapshotId())
                || !selection.schemaIdentity().equals(actual.schemaIdentity())
                || !descriptor.equals(requireVisibleDescriptor(
                        key.catalog(), session.getProperties().get("tenant_id")))) {
            throw new SecurityException("External Iceberg selection changed during planning");
        }
        return plan.splits();
    }

    /** Only the trusted selected-source qualifier may inspect a verified nonserving declaration. */
    @Internal
    public CatalogDescriptor requireRetainedSourceDescriptor(String name, String tenant) {
        var descriptor = requireTenantDescriptor(name, tenant);
        if (descriptor.deploymentUse() == CatalogDeploymentUse.PRIVATE_RETAINED_METADATA
                && !descriptor.identity().equals(privateMetadata.get(name))) {
            throw new CatalogAccessDeniedException("Private metadata catalog deployment is not locally verified");
        }
        return descriptor;
    }

    private CatalogDescriptor requireTenantDescriptor(String name, String tenant) {
        CatalogDescriptor descriptor = store.getCatalogDescriptor(name)
                .orElseThrow(() -> new CatalogNotFoundException("Catalog '" + name + "' not found"));
        if (!descriptor.allowedTenants().isEmpty()
                && (tenant == null || !descriptor.allowedTenants().contains(tenant))) {
            throw new CatalogAccessDeniedException("Catalog '" + name + "' not found");
        }
        return descriptor;
    }

    /**
     * Validates a replacement handle, then atomically publishes the next revision,
     * immutable history and invalidation under the repository's predecessor fence.
     * Failed or unknown commits never compensate by deleting the durable deployment.
     */
    public void alterProperties(String name, String tenant, Map<String, String> updates) {
        alterProperties(name, tenant, updates, List.of());
    }

    /**
     * Publishes updates and removals of connector properties under one revision fence.
     * A removal that does not exist is reported as missing and changes nothing.
     */
    public CatalogPropertyMutation alterProperties(String name, String tenant,
            Map<String, String> updates, List<String> removals) {
        CatalogHandle previous;
        CatalogDescriptor published;
        List<String> updated;
        List<String> removed;
        List<String> missing;
        synchronized (this) {
            CatalogDescriptor current = requireVisibleDescriptor(name, tenant);
            if (registering.contains(name)) {
                throw new CatalogBackendException("Catalog registration in progress: " + name);
            }
            if (updates.isEmpty() && removals.isEmpty()) {
                throw new IllegalArgumentException("Catalog property mutation requires an update or a removal");
            }
            if (updates.keySet().stream().anyMatch("connector"::equalsIgnoreCase)) {
                throw new IllegalArgumentException(
                        "ALTER CATALOG requires connector properties and cannot replace its provider");
            }
            if (removals.stream().anyMatch("connector"::equalsIgnoreCase)) {
                throw new IllegalArgumentException("The catalog provider property cannot be removed");
            }
            var properties = new HashMap<>(current.properties());
            updated = List.copyOf(updates.keySet());
            removed = removals.stream().filter(properties::containsKey).toList();
            missing = removals.stream().filter(key -> !properties.containsKey(key)).toList();
            properties.putAll(updates);
            removed.forEach(properties::remove);
            published = new CatalogDescriptor(name, current.type(), current.provider(),
                    current.state(), properties, current.comment(), current.allowedTenants(),
                    current.incarnationId(), Math.incrementExact(current.revision()));
            published = sealForPublication(published);
            CatalogHandle replacement = createHandle(published);
            try {
                store.saveCatalogDescriptor(published);
            } catch (RuntimeException | Error failure) {
                abandonHandle(replacement, failure);
                throw failure;
            }
            previous = catalogs.put(name, replacement);
            if (previous != null) markRetired(previous);
        }
        // Durable publication and membership have already changed. Provider cleanup is independent.
        if (previous != null) retirements.tryClose(previous);
        reconcileControlRecords(name, published);
        return new CatalogPropertyMutation(updated, removed, missing);
    }

    /**
     * Re-pins this catalog's controlled tables to the revision the caller just published.
     *
     * <p>The ownership fence refuses a record pinned to any other revision, so the owner that
     * advanced the revision must reconcile them or the whole catalog becomes unreadable. Records
     * of another incarnation are never rebound, so a recreated catalog still inherits nothing.</p>
     */
    private void reconcileControlRecords(String name, CatalogDescriptor published) {
        var deployment = new CatalogDeploymentIdentity(published.incarnationId(), published.revision());
        try {
            int rebound = tableControl.reconcileCatalogRevision(name, deployment);
            if (rebound > 0) {
                LOG.info("event=catalog_control_records_reconciled catalog={} revision={} records={}",
                        name, published.revision(), rebound);
            }
        } catch (RuntimeException | Error failure) {
            throw new CatalogBackendException("Catalog '" + name + "' advanced to revision "
                    + published.revision() + " but its controlled tables could not be reconciled; "
                    + "repeat the property change to reconcile them", failure);
        }
    }

    /** Binds tenant visibility and conditional deletion to exactly the same durable revision. */
    public void unregister(String name, String tenant) {
        CatalogHandle dropped;
        synchronized (this) {
            var visible = requireVisibleDescriptor(name, tenant);
            var handle = catalogs.get(name);
            if (handle == null || !visible.identity().equals(handle.getDescriptor().identity())) {
                throw new CatalogBackendException("Catalog deployment changed before drop: " + name);
            }
            dropped = dropCurrentCatalog(name);
        }
        finishDrop(name, dropped);
    }

    /** Drops the deployment represented by the local handle using its immutable revision. */
    public void unregister(String name) {
        CatalogHandle dropped;
        synchronized (this) {
            dropped = dropCurrentCatalog(name);
        }
        finishDrop(name, dropped);
    }

    /** Called under the registry lock; transfers ownership after the acknowledged conditional delete. */
    private CatalogHandle dropCurrentCatalog(String name) {
        CatalogHandle handle = catalogs.get(name);
        if (handle == null) {
            throw new CatalogNotFoundException("Catalog '" + name + "' not found");
        }
        if (!store.deleteCatalogDescriptor(handle.getDescriptor().identity())) {
            throw new CatalogBackendException("Catalog deployment changed before drop: " + name);
        }
        catalogs.remove(name);
        markRetired(handle);
        dispatchEvent(new MetadataEvent.CatalogDroppedEvent(name));
        return handle;
    }

    private void finishDrop(String name, CatalogHandle handle) {
        retirements.tryClose(handle);
        LOG.info("Unregistered catalog, catalog={}", name);
    }

    /** Looks up a catalog by name, failing if missing or suspended. */
    @Override
    public CatalogHandle getCatalog(String name) {
        CatalogHandle handle = catalogs.get(name);
        if (handle == null) {
            handle = loadDurableCatalog(name);
        }
        if (handle == null) {
            throw new CatalogNotFoundException("Catalog '" + name + "' not found");
        }
        if (handle.getState() == CatalogState.SUSPENDED) {
            throw new CatalogSuspendedException("Catalog '" + name + "' is suspended");
        }
        return handle;
    }

    /**
     * Loads a serving deployment this process has not loaded yet. The durable store owns catalog
     * membership, so any coordinator can serve a catalog a peer registered without waiting for the
     * next reconcile. A load failure propagates; it is never reported as an absent catalog.
     */
    private synchronized CatalogHandle loadDurableCatalog(String name) {
        CatalogHandle loaded = catalogs.get(name);
        if (loaded != null || registering.contains(name)) {
            return loaded;
        }
        // A process without a durable membership store cannot read a catalog through; the name is absent.
        if (store == null) {
            return null;
        }
        CatalogDescriptor descriptor = store.getCatalogDescriptor(name)
                .filter(candidate -> candidate.deploymentUse() == CatalogDeploymentUse.SERVING)
                .orElse(null);
        if (descriptor == null) {
            return null;
        }
        loadCatalog(descriptor);
        LOG.info("event=catalog_read_through_loaded catalog={}", name);
        return catalogs.get(name);
    }

    /** Install the durable commit sink before any newly opened serving handle is made visible. */
    public synchronized CommitSubscription subscribeToCommits(CommitListener listener) {
        if (commitSubscription != null) {
            throw new IllegalStateException("A durable catalog commit subscription is already installed");
        }
        var subscription = new CommitSubscription(java.util.Objects.requireNonNull(listener, "listener"));
        for (var handle : catalogs.values()) {
            subscription.attach(handle);
        }
        commitSubscription = subscription;
        return subscription;
    }

    /** Admission follows the actual handle that acknowledged the sink, including replacement and read-through. */
    public final class CommitSubscription implements AutoCloseable {
        private final CommitListener listener;
        private final Set<CatalogHandle> attached = java.util.Collections.newSetFromMap(new IdentityHashMap<>());

        private CommitSubscription(CommitListener listener) {
            this.listener = listener;
        }

        private void attach(CatalogHandle handle) {
            if (handle.getDescriptor().type() != CatalogType.CONNECTOR) return;
            try {
                handle.registerCommitListener(listener);
                attached.add(handle);
            } catch (UnsupportedOperationException unsupported) {
                LOG.debug("event=commit_listener_unsupported catalog={}", handle.getDescriptor().name());
            }
        }

        public boolean covers(String catalog) {
            synchronized (CatalogRegistry.this) {
                return commitSubscription == this && attached.contains(catalogs.get(catalog));
            }
        }

        @Override
        public void close() {
            synchronized (CatalogRegistry.this) {
                if (commitSubscription == this) commitSubscription = null;
                attached.clear();
            }
        }
    }

    /** The handle and metadata selected together for one resolved catalog access. */
    public record QueryCatalog(CatalogHandle handle, ConnectorMetadata metadata) {}

    @Override
    public ConnectorMetadata metadataForQuery(String name, ConnectorSession session) {
        return queryCatalog(name, session).metadata();
    }

    /** Returns the exact data providers associated with this query's winning metadata revision. */
    public QueryCatalog queryCatalog(String name, ConnectorSession session) {
        if (session.getQueryAuthority().isEmpty()) {
            var handle = getCatalog(name);
            return new QueryCatalog(handle, handle.getMetadata(session));
        }
        var scope = ConnectorMetadataScope.require(session.getQueryAuthority().orElseThrow());
        var retained = scope.acquireMetadata(name, () -> acquireMetadata(name, session));
        if (!(retained instanceof CatalogLease lease) || lease.registry != this) {
            throw new IllegalStateException("Query metadata has a different catalog owner: " + name);
        }
        return lease.catalog;
    }

    private CatalogLease acquireMetadata(String name, ConnectorSession session) {
        var handle = retainForQuery(name);
        try {
            return new CatalogLease(this, new QueryCatalog(handle,
                    java.util.Objects.requireNonNull(handle.getMetadata(session), "catalog metadata")));
        } catch (RuntimeException | Error failure) {
            try {
                releaseFromQuery(handle);
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private record CatalogLease(CatalogRegistry registry, QueryCatalog catalog) implements ConnectorMetadataLease {
        @Override public ConnectorMetadata metadata() { return catalog.metadata(); }
        @Override public void release() { registry.releaseFromQuery(catalog.handle()); }
    }

    /** Retains the exact handle until the metadata query has released its connector resources. */
    public synchronized CatalogHandle retainForQuery(String name) {
        CatalogHandle handle = getCatalog(name);
        queryLeases.merge(handle, 1, Math::addExact);
        return handle;
    }

    /** Releases one query's reference; the last borrower transfers an obsolete handle to retirement. */
    public void releaseFromQuery(CatalogHandle handle) {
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

    /** Transfers an evicted handle exactly once, preserving existing query leases. */
    private synchronized void markRetired(CatalogHandle handle) {
        if (commitSubscription != null) commitSubscription.attached.remove(handle);
        if (queryLeases.containsKey(handle)) {
            retired.add(handle);
        } else {
            retirements.enqueue(handle);
        }
    }

    public List<String> listCatalogNames() {
        return List.copyOf(catalogs.keySet());
    }

    /**
     * Serving catalog names from the durable authority, including deployments this process has
     * not loaded yet. Callers that must not observe a coordinator-local cache read through here;
     * {@link #getCatalog(String)} loads any of these names on demand.
     */
    public List<String> listDurableCatalogNames() {
        return store.listAllCatalogDescriptors().stream()
                .filter(descriptor -> descriptor.deploymentUse() == CatalogDeploymentUse.SERVING)
                .map(CatalogDescriptor::name)
                .toList();
    }

    /** Resolves the deployment authority and rejects a stale local connector handle. */
    public CatalogDeploymentIdentity requireCurrentCatalogIdentity(String name) {
        return catalogIdentities.apply(name);
    }

    /** Loads only the tenant-visible exact serving descriptor for a cold metadata lookup. */
    public synchronized CatalogDeploymentIdentity requireCurrentMetadataReadIdentity(String name, String tenant) {
        if (catalogs.get(name) == null) {
            if (registering.contains(name)) {
                throw new CatalogBackendException("Catalog registration in progress: " + name);
            }
            var visible = requireVisibleDescriptor(name, tenant);
            if (visible.state() == CatalogState.SUSPENDED) {
                throw new CatalogSuspendedException("Catalog '" + name + "' is suspended");
            }
            // Do not look up a second descriptor for the factory: a new owner might not be visible
            // to this caller. The usual current-deployment check below still rejects a racing change.
            loadCatalog(visible);
        }
        return requireCurrentCatalogIdentity(name);
    }

    /** Ownership and write-admission authority for tables in every catalog. */
    @Override
    public TableControlService tableControl() {
        return tableControl;
    }

    /** Exact private source proof is explicitly supplied by the authorized selected compiler. */
    @Override
    public TableReadAuthority retainedMetadataTableControl(QualifiedTableName table,
            SourceCatalogDeployment deployment, String tenant) {
        if (!table.catalog().equals(deployment.catalog()) || tenant == null || tenant.isBlank()) {
            throw new CatalogAccessDeniedException("Exact metadata-only source has the wrong catalog or tenant");
        }
        var expected = new CatalogDeploymentIdentity(deployment.incarnation(), deployment.revision());
        return tableControl.borrowRetainedMetadataAuthority(table, expected, () -> {
            var descriptor = requireRetainedSourceDescriptor(deployment.catalog(), tenant);
            if (!ConnectorFormat.PAIMON.connectorId().equals(descriptor.provider())
                    || descriptor.state() != CatalogState.ACTIVE) {
                throw new CatalogAccessDeniedException("Exact metadata-only Paimon catalog is unavailable");
            }
            return new CatalogDeploymentIdentity(descriptor.incarnationId(), descriptor.revision());
        });
    }

    /** Revalidates the policy snapshot's exact owner using the same retained metadata read authority. */
    public void requireRetainedMetadataPolicyTarget(
            org.pangrova.security.api.authorization.TableReadPolicySource.Target target,
            Optional<java.util.UUID> observedTableId) {
        var scope = target.metadataScope().orElseThrow();
        var table = new QualifiedTableName(target.catalog(), target.schema(), target.table());
        var authority = retainedMetadataTableControl(table, scope.deployment(), scope.tenant());
        var current = authority.findForRead(table, "Exact metadata policy target");
        if (!current.map(TableControlRecord::tableId).equals(observedTableId)) {
            throw new CatalogAccessDeniedException("Exact metadata policy table owner changed");
        }
        current.ifPresent(owner -> authority.requireRetainedReadIdentity(
                owner, scope.physical(), "Exact metadata policy target"));
    }

    /** Returns a stateless policy facade over the shared stable-identity authority. */
    public TablePolicyAssignmentService tableGovernance() {
        return governance.get();
    }

    /** Fences an already observed PostgreSQL deployment against the serving catalog handle. */
    public void requireLocalDeployment(org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity observed) {
        catalogIdentities.requireLocal(observed);
    }

    /** Statistics collected for controlled tables, keyed by stable table ID. */
    public TableControlStatisticsService tableStatistics() {
        return tableStatistics;
    }

    /** Maintenance policies and history shared by SQL and scheduled maintenance. */
    public TableControlMaintenanceService tableMaintenance() {
        return tableMaintenance;
    }

    /** Reads the current durable serving descriptor, independent of local handle state. */
    public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
        return store.getCatalogDescriptor(name).filter(descriptor ->
                descriptor.deploymentUse() == CatalogDeploymentUse.SERVING);
    }

    /** Historical deployments are read from the durable store, not the live handle cache. */
    public Optional<CatalogDescriptor> findCatalogDescriptorRevision(
            String name, String incarnationId, long revision) {
        return store.findCatalogDescriptorRevision(name, incarnationId, revision);
    }

    /** Shuts down the health monitor and retires all registered catalogs. */
    public void shutdown() {
        healthMonitor.stop();
        synchronized (this) {
            if (commitSubscription != null) commitSubscription.close();
            catalogs.values().forEach(this::markRetired);
            catalogs.clear();
            privateMetadata.clear();
        }
        // Try every queued handle once; failures stay owned and are surfaced to the shutdown caller.
        retirements.closePending();
        synchronized (this) {
            if (!retired.isEmpty() || retirements.size() != 0) {
                throw new IllegalStateException("Catalog registry still owns borrowed or closing retired handles");
            }
        }
        LOG.info("CatalogRegistry shut down");
    }

    /**
     * Detects and repairs divergence between the local in-memory catalog registry
     * and the authoritative shared store (catalog_definitions).
     *
     * <p>Called at leader election time (Task 38 / G-META-02) to ensure the newly
     * promoted leader has a consistent view of all catalogs. Divergence can occur
     * when a peer coordinator adds or drops catalogs while this node was standby
     * and the invalidation-log propagation had not yet been polled.</p>
     *
     * <p>Reconciliation:
     * <ul>
     *   <li>Catalogs in the store but not in local registry are loaded (peer-added).</li>
     *   <li>Catalogs in local registry but not in the store are removed (peer-dropped).</li>
     *   <li>Load failures are isolated: a failing catalog does not block others.</li>
     * </ul></p>
     *
     * @return a report describing what was loaded, removed, and what failed
     */
    public DivergenceReport reconcileFromStore() {
        retirements.retryPending();
        List<String> loaded = new ArrayList<>();
        List<String> removed = new ArrayList<>();
        List<String> loadFailed = new ArrayList<>();
        List<CatalogHandle> replaced = new ArrayList<>();
        synchronized (this) {
            Map<String, CatalogDescriptor> storeByName = indexStoreDescriptors();
            Set<String> localNames = new HashSet<>(catalogs.keySet());
            localNames.addAll(privateMetadata.keySet());
            loadChangedCatalogs(storeByName, loaded, loadFailed, replaced);
            removeObsoleteCatalogs(storeByName.keySet(), localNames, removed, replaced);
        }
        replaced.forEach(retirements::tryClose);

        DivergenceReport report = new DivergenceReport(loaded, removed, loadFailed);

        if (!report.isEmpty()) {
            LOG.info("event=catalog_reconcile_complete loaded={} removed={} loadFailed={}",
                    loaded.size(), removed.size(), loadFailed.size());
        } else {
            LOG.debug("event=catalog_reconcile_complete divergence=none");
        }

        return report;
    }

    /**
     * Installs the complete fixed descriptor roster already verified by the
     * selected Meta baseline transport. This is local handle/cache convergence,
     * not a durable catalog mutation or readiness receipt. The caller must
     * keep query admission closed and submit the original exact baseline proof
     * only after this complete local installation succeeds.
     */
    @Internal
    public DivergenceReport reconcileVerifiedRoster(List<CatalogDescriptor> verifiedDescriptors,
            int maximumCatalogs, MetadataCache cache) {
        return reconcileVerifiedCatalogs(verifiedDescriptors, maximumCatalogs, cache, true);
    }

    /** Exact affected Current cells from the same pinned journal interval. Unlisted names are
     * not evidence of deletion; an absent affected row requires a full authoritative resync.
     */
    @Internal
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
            if (!registering.isEmpty()) throw new IllegalStateException("Local catalog publication in progress");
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

    private void requireSameImmutableDefinitions(Map<String, CatalogDescriptor> selected) {
        for (var descriptor : selected.values()) {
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

    /**
     * Reconciles exactly one catalog against storage, without leadership.
     *
     * <p>Peer coordinators only reconcile on the leader-gated periodic sync, so a catalog
     * altered or dropped by another coordinator would otherwise leave this JVM serving a
     * stale handle until a failover. This scoped variant converges the single named catalog
     * on the cross-coordinator invalidation signal, using the same read, replacement and
     * retirement path as {@link #reconcileFromStore()} so a peer converges identically.</p>
     *
     * @param name the catalog name carried by the invalidation entry
     * @return a report describing what was loaded, removed, and what failed
     * @throws IllegalArgumentException when the name is blank
     */
    public DivergenceReport reconcileCatalog(String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Catalog name must not be blank");
        }
        retirements.retryPending();
        List<String> loaded = new ArrayList<>();
        List<String> removed = new ArrayList<>();
        List<String> loadFailed = new ArrayList<>();
        List<CatalogHandle> replaced = new ArrayList<>();
        synchronized (this) {
            Map<String, CatalogDescriptor> storeByName = new HashMap<>();
            store.getCatalogDescriptor(name).ifPresent(descriptor -> storeByName.put(name, descriptor));
            loadChangedCatalogs(storeByName, loaded, loadFailed, replaced);
            removeObsoleteCatalogs(storeByName.keySet(), Set.of(name), removed, replaced);
        }
        replaced.forEach(retirements::tryClose);

        DivergenceReport report = new DivergenceReport(loaded, removed, loadFailed);

        if (!report.isEmpty()) {
            LOG.info("event=catalog_invalidation_reconciled catalog={} loaded={} removed={} loadFailed={}",
                    name, loaded.size(), removed.size(), loadFailed.size());
        }

        return report;
    }

    /** Indexes all store descriptors by catalog name. */
    private Map<String, CatalogDescriptor> indexStoreDescriptors() {
        Map<String, CatalogDescriptor> storeByName = new HashMap<>();
        for (CatalogDescriptor d : store.listAllCatalogDescriptors()) {
            storeByName.put(d.name(), d);
        }
        return storeByName;
    }

    /** Refreshes handles whose local incarnation or revision differs from current storage. */
    private void loadChangedCatalogs(Map<String, CatalogDescriptor> descriptors,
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
            return serving == null && descriptor.identity().equals(privateMetadata.get(descriptor.name()));
        }
        return serving != null && serving.getDescriptor().identity().equals(descriptor.identity());
    }

    /** Removes catalogs present locally but missing from the store. */
    private void removeObsoleteCatalogs(Set<String> storeNames, Set<String> localNames,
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

    /**
     * Report of divergence found and repaired by {@link #reconcileFromStore()}.
     *
     * @param loaded     catalog names that were loaded from the store (peer-added)
     * @param removed    catalog names that were removed from local registry (peer-dropped)
     * @param loadFailed catalog names that failed to load (isolated, did not block others)
     */
    public record DivergenceReport(List<String> loaded, List<String> removed, List<String> loadFailed) {
        /** Freezes the reconciliation result independently of the producer's working lists. */
        public DivergenceReport {
            loaded = List.copyOf(loaded);
            removed = List.copyOf(removed);
            loadFailed = List.copyOf(loadFailed);
        }

        /** Returns true if no divergence was found. */
        public boolean isEmpty() {
            return loaded.isEmpty() && removed.isEmpty() && loadFailed.isEmpty();
        }
    }

    /** Reads shared deployment authority without capturing a partially constructed registry. */
    private static final class CatalogDeploymentResolver implements Function<String, CatalogDeploymentIdentity> {
        private final CatalogDeploymentRepository store;
        private final Map<String, CatalogHandle> handles;

        CatalogDeploymentResolver(CatalogDeploymentRepository store, Map<String, CatalogHandle> handles) {
            this.store = store;
            this.handles = handles;
        }

        @Override
        public CatalogDeploymentIdentity apply(String name) {
            var local = localDescriptor(name);
            var current = store.findCurrentDeployment(name)
                    .orElseThrow(() -> new CatalogNotFoundException("Catalog '" + name + "' was removed"));
            requireMatching(local, current.incarnationId(), current.revision());
            return new CatalogDeploymentIdentity(current.incarnationId(), current.revision());
        }

        void requireLocal(org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity observed) {
            requireMatching(localDescriptor(observed.catalogName()), observed.incarnationId(), observed.revision());
        }

        Optional<TableReadOwnerStore.ReadOwnerObservation> observeReadOwner(
                TableReadOwnerStore joined, QualifiedTableName table) {
            return joined.observeReadOwner(table.catalog(), table.schema(), table.table()).map(observed -> {
                String catalog = observed.record().catalog();
                var local = localDescriptor(catalog);
                var current = observed.deployment().orElseThrow(() ->
                        new CatalogNotFoundException("Catalog '" + catalog + "' was removed"));
                requireMatching(local, current.incarnationId(), current.revision());
                return observed;
            });
        }

        Map<TableControlRecord, TableStatisticsSnapshotStore.Observation> observePlanningStatistics(
                TableStatisticsSnapshotStore joined, Set<TableControlRecord> owners) {
            Map<String, CatalogDescriptor> local = new HashMap<>();
            for (var owner : owners) {
                local.computeIfAbsent(owner.catalog(), this::localDescriptor);
            }
            var observed = joined.observeForPlanning(owners);
            for (var owner : owners) {
                var current = observed.get(owner).deployment().orElseThrow(() ->
                        new CatalogNotFoundException("Catalog '" + owner.catalog() + "' was removed"));
                requireMatching(local.get(owner.catalog()), current.incarnationId(), current.revision());
            }
            return observed;
        }

        boolean matchesReadOwner(TableReadOwnerStore joined, TableControlRecord expected) {
            if (!joined.matchesCurrentReadOwner(expected)) return false;
            requireMatching(localDescriptor(expected.catalog()),
                    expected.catalogIncarnationId(), expected.catalogRevision());
            return true;
        }

        private CatalogDescriptor localDescriptor(String name) {
            CatalogHandle handle = handles.get(name);
            if (handle == null) {
                throw new CatalogNotFoundException("Catalog '" + name + "' not found");
            }
            if (handle.getState() == CatalogState.SUSPENDED) {
                throw new CatalogSuspendedException("Catalog '" + name + "' is suspended");
            }
            return handle.getDescriptor();
        }

        private static void requireMatching(CatalogDescriptor local, String incarnation, long revision) {
            if (!incarnation.equals(local.incarnationId()) || revision != local.revision()) {
                throw new org.pangrova.security.api.exception.AccessDeniedException(
                        "Catalog deployment changed for " + local.name()
                                + "; reload the local catalog before admission");
            }
        }
    }

    private CatalogDescriptor sealForPublication(CatalogDescriptor descriptor) {
        if (descriptor.type() == CatalogType.CONNECTOR && connectorHandleFactory != null) {
            return connectorHandleFactory.sealForPublication(descriptor);
        }
        return descriptor;
    }

    private void loadCatalog(CatalogDescriptor descriptor) {
        if (descriptor.deploymentUse() == CatalogDeploymentUse.PRIVATE_RETAINED_METADATA) {
            if (connectorHandleFactory == null) {
                throw new CatalogProviderNotFoundException(
                        "No private metadata authority for '" + descriptor.name() + "'");
            }
            connectorHandleFactory.verifyPrivateMetadata(descriptor);
            privateMetadata.put(descriptor.name(), descriptor.identity());
            return;
        }
        // A subscription installed between opening and publishing must see this handle.
        synchronized (this) {
            CatalogHandle handle = createHandle(descriptor);
            catalogs.put(descriptor.name(), handle);
        }
    }

    private synchronized CatalogHandle createHandle(CatalogDescriptor descriptor) {
        if (descriptor.deploymentUse() != CatalogDeploymentUse.SERVING) {
            throw new IllegalArgumentException("A private metadata declaration has no serving handle");
        }
        var handle = switch (descriptor.type()) {
            case INTERNAL -> new InternalCatalogHandle(descriptor);
            case CONNECTOR -> createConnectorHandle(descriptor);
            case FEDERATION -> createFederationHandle(descriptor);
        };
        try {
            if (commitSubscription != null) commitSubscription.attach(handle);
            return handle;
        } catch (RuntimeException | Error failure) {
            abandonHandle(handle, failure);
            throw failure;
        }
    }

    private void abandonHandle(CatalogHandle handle, Throwable failure) {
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

    private void dispatchEvent(MetadataEvent event) {
        if (eventDispatcher != null) {
            eventDispatcher.dispatch(event);
        }
    }

    private void tryDeleteDescriptor(CatalogDescriptor descriptor, RuntimeException originalError) {
        try {
            store.deleteCatalogDescriptor(descriptor.identity());
        } catch (RuntimeException cleanupError) {
            // F-META-002: preserve the causal chain — attach the cleanup failure as a suppressed
            // exception on the original error (which register() re-throws), so callers see both
            // the registration failure and that compensation cleanup also failed.
            originalError.addSuppressed(cleanupError);
            LOG.error("event=catalog_registration_cleanup_failed catalog={} originalError={} cleanupError={}",
                    descriptor.name(), originalError.getMessage(), cleanupError.getMessage(), cleanupError);
        }
    }
}
