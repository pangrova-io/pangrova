package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;
import org.pangrova.protocol.catalog.LanceOrdinaryPlanResult;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.LanceRecordedPlanObservation;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;

import java.util.List;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Supplier;

/** Actual installed original Lance planner host; declaration credentials and Native resources stay in the Worker. */
@Internal
public final class CatalogLancePlanningResources {
    private final WorkerCatalogRegistry catalogs;
    private final ConnectorPluginInventory plugins;
    private final BiFunction<SourceCatalogDeclaration, String, ManagedSourceCatalog> authorities;

    CatalogLancePlanningResources(WorkerCatalogRegistry catalogs, ConnectorPluginInventory plugins,
            BiFunction<SourceCatalogDeclaration, String, ManagedSourceCatalog> authorities) {
        this.catalogs = Objects.requireNonNull(catalogs);
        this.plugins = Objects.requireNonNull(plugins);
        this.authorities = Objects.requireNonNull(authorities);
    }

    /** The existing explicitly trusted host supplies the actual original maintenance owner, not a stage receipt. */
    public Session open(CompactionPlanningRequest request, LanceOrdinaryRewriteGroup.Profile profile,
            NodeMemoryPool node, MemoryArbitrator arbitrator, Runnable requireOwned) {
        requireOwned.run();
        var service = plugins.acquireService(request.catalog().getConnectorProvider(),
                LanceCompactionCatalogFormat.class)
                .orElseThrow(() -> new IllegalStateException("No installed original Lance maintenance format"));
        try {
            var declaration = catalogs.acquirePrivateDeclaration(request.catalog(), request.tenant(), raw -> {
                if (!request.matchesDeployment(raw)) throw new IllegalArgumentException("Original declaration changed");
            });
            try {
                var selected = declaration.declaration();
                var authority = Objects.requireNonNull(authorities.apply(selected.declaration(), request.tenant()));
                var host = ConnectorServiceLease.captureHostContext();
                LanceCompactionCatalogFormat.PlanningAccess original = originalRequest -> host.call(() -> {
                    if (!request.equals(originalRequest)
                            || !(authority instanceof LanceCompactionAuthority.Provider provider)) {
                        throw new IllegalArgumentException("Original Lance planning authority is unavailable");
                    }
                    requireOwned.run();
                    var head = authority.load(request.key()).orElseThrow();
                    var snapshot = authority.snapshot(head);
                    return provider.lanceCompactionAuthority().openPlanningSource(
                            new LanceCompactionAuthority.PlanningAdmission(request, snapshot));
                });
                var source = service.call(format ->
                        format.openPlanningSource(selected.declaration(), request, original));
                requireOwned.run();
                var storage = NativeStorageScopeResolver.create(
                        request.catalog(), request.tenant(), selected.resolved());
                var planner = CatalogLanceNativePlanner.open(request, source, profile, storage, node, arbitrator);
                return new Session(request, declaration, service, original, planner);
            } catch (RuntimeException | Error failure) {
                declaration.close();
                throw failure;
            }
        } catch (RuntimeException | Error failure) {
            service.close();
            throw failure;
        }
    }

    /** Keeps the exact original declaration, plugin and Native read owner alive until actual local join. */
    public static final class Session implements AutoCloseable {
        private final CompactionPlanningRequest request;
        private final WorkerCatalogRegistry.DeclarationLease declaration;
        private final ConnectorServiceLease<LanceCompactionCatalogFormat> service;
        private final LanceCompactionCatalogFormat.PlanningAccess access;
        private final CatalogLanceNativePlanner planner;
        private final Lifetime lifetime;

        private Session(CompactionPlanningRequest request, WorkerCatalogRegistry.DeclarationLease declaration,
                ConnectorServiceLease<LanceCompactionCatalogFormat> service,
                LanceCompactionCatalogFormat.PlanningAccess access,
                CatalogLanceNativePlanner planner) {
            this.request = request;
            this.declaration = declaration;
            this.service = service;
            this.access = access;
            this.planner = planner;
            lifetime = new Lifetime(planner::cancel, planner::close, service::close, declaration::close);
        }

        /** Actual SDK plan pages, independently rechecked against the original current catalog before return. */
        public List<CompactionPlanPage> plan(Runnable requireOwned) {
            return prepare(requireOwned).pages();
        }

        /** Retain the original plan evidence needed to distinguish no eligible work from a missing result. */
        public LanceOrdinaryPlanResult.Prepared prepare(Runnable requireOwned) {
            return lifetime.run(() -> prepareOriginal(requireOwned));
        }

        /** Exports only the bounded facts after the actual Native join and original read-only source recheck. */
        public LanceRecordedPlanObservation prepareObservation(Runnable requireOwned) {
            return prepare(requireOwned).observation();
        }

        private LanceOrdinaryPlanResult.Prepared prepareOriginal(Runnable requireOwned) {
            requireOwned.run();
            var prepared = planner.prepare(requireOwned);
            planner.close();
            requireOwned.run();
            var observed = service.call(format -> format.openPlanningSource(declaration.declaration().declaration(),
                    request, access));
            prepared.requireOriginal(request, observed);
            requireOwned.run();
            return prepared;
        }

        /** Cancel only the owned original metadata read, not any stage or publication. */
        public void cancel() { lifetime.cancel(); }

        @Override public void close() { lifetime.close(); }
    }

    /** Orders the actual three dependent resources, including the independent post-plan catalog recheck. */
    static final class Lifetime implements AutoCloseable {
        private final Runnable cancelNative;
        private final List<Runnable> release;
        private int retired;
        private boolean entered;
        private boolean active;
        private boolean retirementRequested;
        private boolean retiring;

        Lifetime(Runnable cancelNative, Runnable joinNative, Runnable closeService, Runnable closeDeclaration) {
            this.cancelNative = Objects.requireNonNull(cancelNative);
            release = List.of(joinNative, closeService, closeDeclaration);
        }

        <T> T run(Supplier<T> operation) {
            synchronized (this) {
                if (retirementRequested || entered) {
                    throw new IllegalStateException("Original metadata plan owner is no longer available");
                }
                entered = true;
                active = true;
            }
            try {
                T result = operation.get();
                synchronized (this) {
                    active = false;
                    if (retirementRequested) throw new IllegalStateException("Original metadata plan retired");
                }
                return result;
            } finally {
                synchronized (this) {
                    active = false;
                }
            }
        }

        void cancel() {
            synchronized (this) {
                retirementRequested = true;
            }
            cancelNative.run();
        }

        @Override public void close() {
            boolean stillRunning;
            synchronized (this) {
                if (retired == release.size()) return;
                retirementRequested = true;
                stillRunning = active;
                if (!stillRunning) {
                    if (retiring) throw new IllegalStateException("Original metadata owner is retiring");
                    retiring = true;
                }
            }
            if (stillRunning) {
                cancelNative.run();
                throw new IllegalStateException("Original metadata plan has not joined");
            }
            try {
                // A failed earlier join prevents release of its real downstream dependencies.
                while (retired < release.size()) {
                    release.get(retired).run();
                    synchronized (this) {
                        retired++;
                    }
                }
            } finally {
                synchronized (this) {
                    retiring = false;
                }
            }
        }
    }
}
