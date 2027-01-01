package org.pangrova.worker.catalog;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;

/** Owns the tenant-scoped connector cache, counted leases and retriable connector shutdown. */
@ThreadSafe
final class WorkerCatalogRegistry implements AutoCloseable {
    private static final int MAX_CACHED_CATALOG_REVISIONS = 1024;

    private final CatalogDeploymentClient deployments;
    private final ConnectorPluginInventory plugins;
    private final SecretResolver secrets;
    private final int maxCachedCatalogRevisions;
    private final Object catalogLock = new Object();

    private record CacheKey(CatalogRevisionKey revision, boolean ordinaryFileOutput) {}

    /** Access-ordered cache; all accesses are guarded by catalogLock. */
    private final LinkedHashMap<CacheKey, CatalogEntry> catalogs =
            new LinkedHashMap<>(16, 0.75f, true);

    /** Eviction transfers ownership here until shutdown actually completes. */
    private final java.util.Set<CatalogEntry> retiringCatalogs =
            java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());

    private boolean closed;
    private int privateDeclarations;

    /** Creates a runtime from trusted deployment and plugin inventories. */
    WorkerCatalogRegistry(
            CatalogDeploymentClient deployments,
            ConnectorPluginInventory plugins,
            SecretResolver secrets) {
        this(deployments, plugins, secrets, MAX_CACHED_CATALOG_REVISIONS);
    }

    WorkerCatalogRegistry(CatalogDeploymentClient deployments, ConnectorPluginInventory plugins,
            SecretResolver secrets, int maxCachedCatalogRevisions) {
        this.deployments = java.util.Objects.requireNonNull(deployments, "deployments");
        this.plugins = plugins;
        this.secrets = java.util.Objects.requireNonNull(secrets, "secrets");
        if (maxCachedCatalogRevisions <= 0) throw new IllegalArgumentException("Invalid catalog cache bound");
        this.maxCachedCatalogRevisions = maxCachedCatalogRevisions;
        if (plugins.registry().names().isEmpty()) {
            throw new IllegalStateException("No Worker connector plugins are installed");
        }
    }

    /** Publishes a validated binding only while this cache still accepts work. */
    void publish(Runnable publishBinding) {
        synchronized (catalogLock) {
            requireOpen();
            publishBinding.run();
        }
    }

    @Override
    public void close() {
        List<CatalogEntry> entries;
        synchronized (catalogLock) {
            closed = true;
            if (privateDeclarations != 0) {
                throw new IllegalStateException("Worker catalog still has active private declaration leases");
            }
            var owned = new java.util.ArrayList<>(catalogs.values());
            owned.addAll(retiringCatalogs);
            entries = List.copyOf(owned);
        }
        Throwable failure = null;
        for (CatalogEntry entry : entries) {
            try {
                synchronized (catalogLock) {
                    if (entry.leases != 0) {
                        throw new IllegalStateException("Worker catalog still has active leases");
                    }
                }
                entry.shutdown.shutdown();
                removeClosedEntry(entry);
            } catch (RuntimeException | Error shutdownFailure) {
                if (failure == null) {
                    failure = shutdownFailure;
                } else if (failure != shutdownFailure) {
                    failure.addSuppressed(shutdownFailure);
                }
            }
        }
        if (failure instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (failure instanceof Error error) {
            throw error;
        }
    }

    private void removeClosedEntry(CatalogEntry entry) {
        synchronized (catalogLock) {
            catalogs.values().removeIf(value -> value == entry);
            retiringCatalogs.remove(entry);
        }
    }

    int size() {
        synchronized (catalogLock) {
            return catalogs.size();
        }
    }

    CatalogEntry acquireCatalog(CatalogExecutionBinding binding, String tenantId) {
        return acquireCatalog(binding, tenantId, false);
    }

    // Metadata-only output connectors must never become ordinary scan/control entries in the LRU.
    CatalogEntry acquireCatalog(CatalogExecutionBinding binding, String tenantId, boolean ordinaryFileOutput) {
        var key = new CacheKey(CatalogRevisionKey.from(binding, tenantId), ordinaryFileOutput);
        CatalogEntry entry;
        CatalogEntry evicted = null;
        boolean retried = false;
        while (true) {
            CatalogEntry retry;
            synchronized (catalogLock) {
                requireOpen();
                entry = catalogs.get(key);
                if (entry != null) {
                    entry.leases++;
                    return entry;
                }
                if (retiringCatalogs.isEmpty()) {
                    if (catalogs.size() >= maxCachedCatalogRevisions) {
                        evicted = evictIdleCatalog();
                    }
                    entry = new CatalogEntry();
                    entry.leases++;
                    catalogs.put(key, entry);
                    break;
                }
                // Only one subsequent miss may claim the failed idle owner's retry.
                // A retirement still in progress or a second retry in this call cannot
                // make room for another connector until the actual drain has settled.
                retry = retried ? null : claimRetirementRetry();
                if (retry == null) {
                    throw new IllegalStateException("Worker catalog shutdown requires retry before new admission");
                }
            }
            retireCatalog(retry);
            retried = true;
        }
        initializeCatalog(key, entry, evicted, binding, tenantId);
        return entry;
    }

    /** Called only under catalogLock; an in-flight retirement cannot be claimed. */
    private CatalogEntry claimRetirementRetry() {
        for (CatalogEntry candidate : retiringCatalogs) {
            if (candidate.retirementRetryable) {
                candidate.retirementRetryable = false;
                return candidate;
            }
        }
        return null;
    }

    /** The same retired connector remains owned until its actual plugin shutdown succeeds. */
    private void retireCatalog(CatalogEntry entry) {
        try {
            entry.shutdown.shutdown();
            removeClosedEntry(entry);
        } catch (RuntimeException | LinkageError failure) {
            synchronized (catalogLock) {
                if (retiringCatalogs.contains(entry)) entry.retirementRetryable = true;
            }
            throw failure;
        }
    }

    /** Removes the least-recently-used unleased entry without closing it under the lock. */
    private CatalogEntry evictIdleCatalog() {
        var candidates = catalogs.entrySet().iterator();
        while (candidates.hasNext()) {
            CatalogEntry entry = candidates.next().getValue();
            if (entry.leases == 0 && entry.ready.isDone()) {
                retiringCatalogs.add(entry);
                candidates.remove();
                return entry;
            }
        }
        throw new IllegalStateException("Worker catalog cache is full of active task leases");
    }

    private void initializeCatalog(
            CacheKey key,
            CatalogEntry entry,
            CatalogEntry evicted,
            CatalogExecutionBinding binding,
            String tenantId) {
        try {
            if (evicted != null) {
                retireCatalog(evicted);
            }
            CatalogRuntime runtime = loadCatalog(entry, binding, tenantId, key.ordinaryFileOutput());
            entry.shutdown.initializationComplete();
            entry.ready.complete(runtime);
        } catch (RuntimeException | Error failure) {
            entry.shutdown.initializationComplete();
            try {
                entry.shutdown.shutdown();
                synchronized (catalogLock) {
                    catalogs.remove(key, entry);
                }
            } catch (RuntimeException | Error cleanup) {
                if (failure != cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
            entry.ready.completeExceptionally(failure);
        }
    }

    static CatalogRuntime awaitCatalog(CatalogEntry entry) {
        try {
            return entry.ready.join();
        } catch (CompletionException failed) {
            if (failed.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (failed.getCause() instanceof Error error) {
                throw error;
            }
            throw failed;
        }
    }

    void releaseCatalog(CatalogEntry entry) {
        synchronized (catalogLock) {
            entry.leases--;
        }
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("Worker catalog runtime is closed");
        }
    }

    private CatalogRuntime loadCatalog(
            CatalogEntry entry, CatalogExecutionBinding binding, String tenantId, boolean ordinaryFileOutput) {
        var verified = verifyDeclaration(binding, tenantId);
        if (ordinaryFileOutput) {
            var raw = verified.declaration().properties();
            if (!CatalogStorageRoutingContract.requiresNativeExecutionBinding(verified.storageContract(), raw)) {
                throw new IllegalArgumentException("The installed catalog does not require a Native storage route");
            }
            var provider = org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(raw.get("warehouse"));
            if (provider == org.pangrova.common.enums.StorageType.S3) {
                CatalogStorageRoutingContract.requireS3Routing(raw);
            } else {
                CatalogStorageRoutingContract.ordinaryOssWriteOptions(raw);
            }
        }
        var selected = resolveDeclaration(verified, tenantId);
        var deployment = selected.declaration().deployment();
        ConnectorFactory factory = selected.factory();
        Map<String, String> resolved = selected.resolved();
        var declaration = selected.declaration();
        // Project the frozen scan authority before opening an SDK catalog. The private
        // output owner still resolves its route only for the issued output location.
        boolean nativeStorage = !ordinaryFileOutput && CatalogStorageRoutingContract.requiresNativeExecutionBinding(
                selected.storageContract(), declaration.properties());
        var storage = nativeStorage ? NativeStorageScopeResolver.create(binding, tenantId, resolved) : null;
        factory.validateConfiguration(resolved);
        Connector connector =
                factory.create(deployment.catalog(), resolved, new WorkerConnectorContext());
        entry.shutdown.attach(connector);
        if (ordinaryFileOutput) {
            return new CatalogRuntime(connector, null, dataset -> NativeStorageScopeResolver.ordinaryWrite(
                    binding, tenantId, dataset, declaration.properties(), resolved));
        }
        return new CatalogRuntime(connector, storage, null);
    }

    /** Borrow the exact current request declaration without opening a mutable connector. */
    DeclarationLease acquirePrivateDeclaration(CatalogExecutionBinding binding, String tenantId) {
        return acquirePrivateDeclaration(binding, tenantId, declaration -> {});
    }

    /** Private read-only external OSS scope with current original Worker admission checked first. */
    CatalogControlLease leaseExternalOssRead(org.pangrova.protocol.v2.TaskRequest original,
            org.pangrova.protocol.v2.DataSplit selected, Runnable requireOriginalOwner,
            java.util.function.Supplier<Runnable> selectRead) {
        requireOriginalOwner.run();
        enterPrivateDeclaration();
        try {
            String tenant = original.getSecurity().getTenantId();
            var verified = verifyDeclaration(selected.getCatalog(), tenant);
            var raw = verified.declaration().properties();
            var route = ExternalIcebergOssReadRoute.requireOriginal(original, selected, raw);
            requireOriginalOwner.run();
            var requireFresh = selectRead.get();
            requireFresh.run();
            var credentials = resolveSecrets(CatalogStorageRoutingContract.externalOssCredentialReferences(raw),
                    tenant);
            var storage = route.project(selected.getCatalog(), tenant, credentials);
            requireFresh.run();
            requireOriginalOwner.run();
            return new CatalogControlLease(this::releasePrivateDeclaration, storage);
        } catch (RuntimeException | Error failure) {
            releasePrivateDeclaration();
            throw failure;
        }
    }

    /** Hold tenant and catalog identity for pure Native schema work without resolving any storage credentials. */
    CatalogControlLease leaseSchema(CatalogExecutionBinding binding, String tenant) {
        enterPrivateDeclaration();
        try {
            var verified = verifyDeclaration(binding, tenant);
            if (!CatalogStorageRoutingContract.requiresNativeExecutionBinding(
                    verified.storageContract(), verified.declaration().properties())) {
                throw new IllegalArgumentException("Catalog does not own Native dataset schemas");
            }
            var identity = org.pangrova.protocol.v2.ObjectStoreExecutionBinding.newBuilder()
                    .setCatalog(binding).setTenantId(tenant).build();
            return new CatalogControlLease(this::releasePrivateDeclaration, identity);
        } catch (RuntimeException | Error failure) {
            releasePrivateDeclaration();
            throw failure;
        }
    }

    /** Qualify the immutable raw declaration before any secret resolution or physical access. */
    DeclarationLease acquirePrivateDeclaration(CatalogExecutionBinding binding, String tenantId,
            java.util.function.Consumer<SourceCatalogDeclaration> qualify) {
        enterPrivateDeclaration();
        try {
            var accepted = verifyDeclaration(binding, tenantId);
            qualify.accept(accepted.declaration());
            return new DeclarationLease(resolveDeclaration(accepted, tenantId));
        } catch (RuntimeException | Error failure) {
            releasePrivateDeclaration();
            throw failure;
        }
    }

    private void enterPrivateDeclaration() {
        synchronized (catalogLock) {
            requireOpen();
            privateDeclarations = Math.incrementExact(privateDeclarations);
        }
    }

    private void releasePrivateDeclaration() {
        synchronized (catalogLock) {
            privateDeclarations--;
        }
    }

    private ResolvedDeclaration resolveDeclaration(VerifiedDeclaration accepted, String tenantId) {
        var declaration = accepted.declaration();
        var resolved = resolveSecrets(declaration.providerProperties(), tenantId);
        CatalogStorageRoutingContract.validateResolved(accepted.storageContract(), declaration.properties(), resolved);
        return new ResolvedDeclaration(declaration, resolved, accepted.factory(), accepted.storageContract());
    }

    /** Metadata-only preflight. Never resolve a tenant secret or create a connector just to recognize a request. */
    SourceCatalogDeclaration inspectDeclaration(CatalogExecutionBinding binding, String tenantId) {
        synchronized (catalogLock) {
            requireOpen();
        }
        return verifyDeclaration(binding, tenantId).declaration();
    }

    private VerifiedDeclaration verifyDeclaration(CatalogExecutionBinding binding, String tenantId) {
        CatalogDeploymentResponse deployment =
                deployments.fetch(
                        binding.getCatalogName(),
                        binding.getCatalogIncarnationId(),
                        binding.getCatalogRevision());
        return verifyDeclaration(binding, tenantId, deployment);
    }

    /** Already selected original private input. Generic CatalogDeploymentLookup is deliberately not called. */
    DeclarationLease acquirePrivatePaimon(org.pangrova.protocol.catalog.PrivatePaimonWriterSource source,
            org.pangrova.protocol.catalog.OriginalSdkWriteQualification role,
            org.pangrova.protocol.v2.TaskRequest task, org.pangrova.protocol.catalog.PaimonWriteTaskContract.Target target,
            java.util.function.Consumer<SourceCatalogDeclaration> requireAppliedOriginal) {
        source.requireSigned(role);
        source.requireTask(task, target);
        enterPrivateDeclaration();
        try {
            var accepted = verifyDeclaration(source.binding(), source.tenant(), source.deployment());
            requireAppliedOriginal.accept(accepted.declaration());
            return new DeclarationLease(resolveDeclaration(accepted, source.tenant()));
        } catch (RuntimeException | Error failure) {
            releasePrivateDeclaration();
            throw failure;
        }
    }

    private VerifiedDeclaration verifyDeclaration(CatalogExecutionBinding binding, String tenantId,
            CatalogDeploymentResponse deployment) {
        requireDeploymentIdentity(binding, deployment);
        validateTenant(deployment, tenantId);
        var factory = plugins.registry().find(deployment.connectorProvider()).orElseThrow(
                () -> new IllegalStateException(
                        "Connector plugin is not installed: " + deployment.connectorProvider()));
        var storage = CatalogStorageRoutingContract.requireInstalledIdentity(
                plugins.registry().storageContract(deployment.connectorProvider()), deployment.storageContract());
        CatalogStorageRoutingContract.validateRaw(storage, deployment.properties());
        var identity = new SourceCatalogDeployment(deployment.catalogName(),
                deployment.catalogIncarnationId(), deployment.catalogRevision());
        var declaration = new SourceCatalogDeclaration(identity,
                deployment.connectorProvider(), deployment.properties(), deployment.allowedTenants(),
                deployment.storageContract());
        return new VerifiedDeclaration(declaration, factory, storage);
    }

    private record VerifiedDeclaration(SourceCatalogDeclaration declaration, ConnectorFactory factory,
            ConnectorStorageContract storageContract) {}

    record ResolvedDeclaration(SourceCatalogDeclaration declaration,
            Map<String, String> resolved, ConnectorFactory factory, ConnectorStorageContract storageContract) {
        ResolvedDeclaration { resolved = Map.copyOf(resolved); }

        @Override public String toString() { return "ResolvedDeclaration[credentials omitted]"; }
    }

    final class DeclarationLease implements AutoCloseable {
        private final ResolvedDeclaration declaration;
        private final AtomicBoolean released = new AtomicBoolean();

        private DeclarationLease(ResolvedDeclaration declaration) { this.declaration = declaration; }

        ResolvedDeclaration declaration() {
            if (released.get()) throw new IllegalStateException("Worker declaration lease is closed");
            return declaration;
        }

        @Override public void close() {
            if (released.compareAndSet(false, true)) releasePrivateDeclaration();
        }
    }

    private Map<String, String> resolveSecrets(Map<String, String> properties, String tenantId) {
        Map<String, String> resolved = new LinkedHashMap<>();
        properties.forEach((key, value) -> resolved.put(key, SecretTemplates.resolve(secrets, value, tenantId)));
        return Map.copyOf(resolved);
    }

    private static void requireDeploymentIdentity(
            CatalogExecutionBinding expected, CatalogDeploymentResponse actual) {
        if (!expected.getCatalogName().equals(actual.catalogName())
                || !expected.getConnectorProvider().equals(actual.connectorProvider())
                || !expected.getCatalogIncarnationId().equals(actual.catalogIncarnationId())
                || expected.getCatalogRevision() != actual.catalogRevision()
                || !CatalogDeploymentFingerprint.matches(
                        expected.getConfigurationFingerprint(), actual)) {
            throw new IllegalStateException("Catalog deployment identity/fingerprint mismatch");
        }
    }

    private static void validateTenant(CatalogDeploymentResponse deployment, String tenantId) {
        if (!deployment.allowedTenants().isEmpty()
                && !deployment.allowedTenants().contains(tenantId)) {
            throw new SecurityException("Tenant is not authorized for catalog deployment");
        }
    }

    record CatalogRuntime(
            Connector connector,
            org.pangrova.protocol.v2.ObjectStoreExecutionBinding storage,
            java.util.function.Function<String, org.pangrova.protocol.v2.ObjectStoreExecutionBinding> ordinaryFile) {
        @Override public String toString() { return "CatalogRuntime[credentials omitted]"; }
    }

    static final class CatalogEntry {
        private final CompletableFuture<CatalogRuntime> ready = new CompletableFuture<>();
        private final CatalogShutdownOwner shutdown = new CatalogShutdownOwner();
        private int leases;
        // Guarded by catalogLock. Set only after an actual failed idle retirement.
        private boolean retirementRetryable;
    }

    private static final class WorkerConnectorContext implements ConnectorContext {
        @Override
        public java.util.Optional<org.pangrova.connector.api.metadata.NativeDatasetControlPlane>
                nativeDatasetControlPlane() {
            return java.util.Optional.empty();
        }
    }
}
