package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.NativeLanceRewriteLease;
import org.pangrova.protocol.maintenance.CompactionCatalogFormat;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Function;

/** One format service qualified by trusted host policy, selected by the immutable, tenant-checked catalog. */
@Internal
public final class CatalogCompactionResources<A, S extends CompactionCatalogFormat<A>>
        implements CompactionWorkerResources {
    private final WorkerCatalogRegistry catalogs;
    private final ConnectorPluginInventory plugins;
    private final Class<S> service;
    private final BiFunction<SourceCatalogDeclaration, String, A> authorities;
    private final Function<S, CompactionCatalogFormat<A>> role;
    private final Path drafts;
    private final long fileLimit;
    private final long spoolLimit;

    CatalogCompactionResources(WorkerCatalogRegistry catalogs, ConnectorPluginInventory plugins,
            Class<S> service, BiFunction<SourceCatalogDeclaration, String, A> authorities,
            Path drafts, long fileLimit, long spoolLimit) {
        this(catalogs, plugins, service, authorities, drafts, fileLimit, spoolLimit, format -> format);
    }

    private CatalogCompactionResources(WorkerCatalogRegistry catalogs, ConnectorPluginInventory plugins,
            Class<S> service, BiFunction<SourceCatalogDeclaration, String, A> authorities, Path drafts,
            long fileLimit, long spoolLimit, Function<S, CompactionCatalogFormat<A>> role) {
        this.role = Objects.requireNonNull(role);
        this.catalogs = Objects.requireNonNull(catalogs);
        this.plugins = Objects.requireNonNull(plugins);
        this.service = Objects.requireNonNull(service);
        this.authorities = Objects.requireNonNull(authorities);
        this.drafts = Objects.requireNonNull(drafts);
        if (!drafts.isAbsolute() || !Files.isDirectory(drafts) || fileLimit <= 0 || spoolLimit < fileLimit) {
            throw new IllegalArgumentException("Compaction requires an existing stage directory and bounded spool");
        }
        this.fileLimit = fileLimit;
        this.spoolLimit = spoolLimit;
    }

    /** Run the selected projection inside each acquired plugin scope, never on a leaked plugin object. */
    CatalogCompactionResources<A, S> withRole(Function<S, CompactionCatalogFormat<A>> projection) {
        return new CatalogCompactionResources<>(catalogs, plugins, service, authorities, drafts,
                fileLimit, spoolLimit, projection);
    }

    @Override public boolean supports(TaskRequest request, CompactionStageCodec.Work work) {
        validate(request, work);
        var selected = plugins.acquireService(work.catalog().getConnectorProvider(), service);
        if (selected.isEmpty()) return false;
        try (var owner = selected.orElseThrow()) {
            var declaration = catalogs.inspectDeclaration(work.catalog(), request.getSecurity().getTenantId());
            return owner.call(format -> role.apply(format)
                    .supportsWorkerCompaction(declaration, request, work, spoolLimit));
        }
    }

    @Override public Lease open(TaskRequest request, CompactionStageCodec.Work work) {
        validate(request, work);
        var serviceOwner = plugins.acquireService(work.catalog().getConnectorProvider(), service)
                .orElseThrow(() -> new IllegalStateException("No installed catalog compaction service"));
        try {
            var tenant = request.getSecurity().getTenantId();
            var declaration = catalogs.acquirePrivateDeclaration(work.catalog(), tenant, raw -> {
                if (!serviceOwner.call(format -> role.apply(format)
                        .supportsWorkerCompaction(raw, request, work, spoolLimit))) {
                    throw new IllegalArgumentException("Catalog deployment does not qualify this compaction stage");
                }
            });
            try {
                var selected = declaration.declaration();
                var access = Objects.requireNonNull(authorities.apply(selected.declaration(), tenant));
                var physical = serviceOwner.call(format -> {
                    var resources = role.apply(format).workerCompactionResources(selected.declaration(), tenant,
                            selected.resolved(), access, drafts, fileLimit, spoolLimit);
                    if (!resources.supports(request, work)) {
                        throw new IllegalStateException("Compaction resources rejected the exact issued task");
                    }
                    return Objects.requireNonNull(resources.open(request, work));
                });
                return new StageLease<>(serviceOwner, declaration, physical, request, work);
            } catch (RuntimeException | Error failure) {
                declaration.close();
                throw failure;
            }
        } catch (RuntimeException | Error failure) {
            serviceOwner.close();
            throw failure;
        }
    }

    private static void validate(TaskRequest request, CompactionStageCodec.Work work) {
        CanonicalTaskRequests.validateForAdmission(request);
        if (!CompactionStageCodec.decodeTask(request).equals(work)) {
            throw new IllegalArgumentException("Compaction resources require the canonical task's exact work");
        }
    }

    private static final class StageLease<S> implements WorkerNativeRewriteLease {
        private final ConnectorServiceLease<S> service;
        private final WorkerCatalogRegistry.DeclarationLease declaration;
        private final Lease physical;
        private final TaskRequest request;
        private final CompactionStageCodec.Work work;
        private final java.util.concurrent.locks.ReentrantLock retirement =
                new java.util.concurrent.locks.ReentrantLock();
        private boolean retiring;
        private boolean closed;

        private StageLease(ConnectorServiceLease<S> service, WorkerCatalogRegistry.DeclarationLease declaration,
                Lease physical, TaskRequest request, CompactionStageCodec.Work work) {
            this.request = request;
            this.work = work;
            this.service = service;
            this.declaration = declaration;
            this.physical = physical;
        }

        @Override public void requireActive() {
            service.call(format -> {
                physical.requireActive();
                return null;
            });
        }

        /** Reaches the provider under the original plugin owner, without waiting on its physical retirement. */
        @Override public void cancel() {
            // The Worker retires the lease only after its running stage has returned.
            // A concurrent retirement therefore has no running stage left to cancel.
            if (!retirement.tryLock()) return;
            try {
                if (retiring || closed) return;
                service.call(format -> {
                    physical.cancel();
                    return null;
                });
            } finally {
                retirement.unlock();
            }
        }

        @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
            var checkpoint = ConnectorServiceLease.hostCallback(requireActive);
            return service.call(format -> physical.stage(attempt, checkpoint));
        }

        @Override public java.util.Optional<NativeSortBudget> nativeSortBudget() {
            return service.call(format -> physical.nativeSortBudget());
        }

        @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive,
                NativeSortResources resources) {
            var checkpoint = ConnectorServiceLease.hostCallback(requireActive);
            return service.call(format -> physical.stage(attempt, checkpoint, resources));
        }

        @Override public java.util.Optional<NativeLanceRewriteLease.Budget> nativeRewriteBudget() {
            return service.call(format -> physical instanceof NativeLanceRewriteLease role
                    ? role.nativeRewriteBudget() : java.util.Optional.empty());
        }

        @Override public ObjectStoreExecutionBinding originalNativeStorageBinding() {
            if (nativeRewriteBudget().isEmpty()) {
                throw new IllegalStateException("Original catalog lease has no Native rewrite role");
            }
            return NativeStorageScopeResolver.ordinaryMaintenance(work.catalog(), request.getSecurity().getTenantId(),
                    work.attempt().plan().table().location(), declaration.declaration());
        }

        @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive,
                NativeLanceRewriteLease.Resources resources) {
            var checkpoint = ConnectorServiceLease.hostCallback(requireActive);
            return service.call(format -> {
                if (!(physical instanceof NativeLanceRewriteLease role)) {
                    throw new IllegalStateException("Original connector lease has no Native rewrite role");
                }
                return role.stage(attempt, checkpoint, resources);
            });
        }

        @Override public void close() {
            retirement.lock();
            try {
                if (closed) return;
                retiring = true;
                // Do not drop the loader or catalog ownership if the physical resource has not joined.
                service.closeAfter(physical::close);
                declaration.close();
                closed = true;
            } finally {
                retirement.unlock();
            }
        }
    }
}
