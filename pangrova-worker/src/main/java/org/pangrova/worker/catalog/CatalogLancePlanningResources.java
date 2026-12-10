package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;

import java.util.List;
import java.util.Objects;
import java.util.function.BiFunction;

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
                return new Session(request, declaration, service, original, source, planner);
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
        private final LanceCompactionAuthority.StageSource original;
        private final CatalogLanceNativePlanner planner;
        private boolean closed;

        private Session(CompactionPlanningRequest request, WorkerCatalogRegistry.DeclarationLease declaration,
                ConnectorServiceLease<LanceCompactionCatalogFormat> service,
                LanceCompactionCatalogFormat.PlanningAccess access,
                LanceCompactionAuthority.StageSource original, CatalogLanceNativePlanner planner) {
            this.request = request;
            this.declaration = declaration;
            this.service = service;
            this.access = access;
            this.original = original;
            this.planner = planner;
        }

        /** Actual SDK plan pages, independently rechecked against the original current catalog before return. */
        public List<CompactionPlanPage> plan(Runnable requireOwned) {
            requireOwned.run();
            var pages = planner.plan(requireOwned);
            planner.close();
            requireOwned.run();
            var observed = service.call(format -> format.openPlanningSource(declaration.declaration().declaration(),
                    request, access));
            if (!original.accepted().equals(observed.accepted())
                    || !original.orderedReceipts().equals(observed.orderedReceipts())
                    || !original.completeMembershipSha256().equals(observed.completeMembershipSha256())) {
                throw new IllegalStateException("Original planning source changed during actual SDK planning");
            }
            requireOwned.run();
            return pages;
        }

        /** Cancel only the owned original metadata read, not any stage or publication. */
        public void cancel() { planner.cancel(); }

        @Override public synchronized void close() {
            if (closed) return;
            // The Native planner refuses to join while its SDK read is still running. Releasing that
            // owner first must not skip the counted plugin grant and declaration lease, or the Worker
            // retains both pins for its whole process life. Retirement commits only once all three
            // have joined, so an unjoined planner stays retryable for a later close.
            ResourceCloser.closeAll(null, planner::close, service::close, declaration::close);
            closed = true;
        }
    }
}
