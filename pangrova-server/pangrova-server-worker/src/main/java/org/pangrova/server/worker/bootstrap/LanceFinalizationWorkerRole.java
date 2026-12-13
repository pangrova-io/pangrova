package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.bootstrap.ownership.WorkerLanceFinalizationDeployment;
import org.pangrova.worker.catalog.CompactionStageChannel;
import org.pangrova.worker.catalog.LanceFinalizationTaskClient;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.file.ObjectStoreAccessorFactory;

import java.util.Objects;
import java.util.function.BiFunction;

/** One explicitly installed final publication or independent observation role, never both. */
@Internal
public record LanceFinalizationWorkerRole(TrustedLanceFinalizationWorkerRelease release,
        BiFunction<SourceCatalogDeclaration, String, ManagedSourceCatalog> authority,
        ResolverFactory local, int maxConcurrent) {
    /** Bind the admitted local catalog only after the existing Worker runtime owns the channel and accessors. */
    @FunctionalInterface
    public interface ResolverFactory {
        LanceFinalizationTaskClient.LocalResolver bind(CompactionStageChannel channel, WorkerCatalogRuntime catalogs,
                ObjectStoreAccessorFactory accessors);
    }

    public LanceFinalizationWorkerRole(TrustedLanceFinalizationWorkerRelease release,
            BiFunction<SourceCatalogDeclaration, String, ManagedSourceCatalog> authority,
            LanceFinalizationTaskClient.LocalResolver local, int maxConcurrent) {
        this(release, authority, (channel, catalogs, accessors) -> Objects.requireNonNull(local), maxConcurrent);
        Objects.requireNonNull(local);
    }

    public LanceFinalizationWorkerRole {
        Objects.requireNonNull(release);
        Objects.requireNonNull(authority);
        Objects.requireNonNull(local);
        if (maxConcurrent <= 0) {
            throw new IllegalArgumentException("Expected bounded Lance finalization concurrency");
        }
    }

    void install(WorkerBootstrap bootstrap, CompactionStageChannel channel, WorkerCatalogRuntime catalogs,
            ObjectStoreAccessorFactory accessors, int stageConcurrency) {
        release.install(bootstrap, new WorkerLanceFinalizationDeployment(release.qualification(),
                authority, LanceFinalizationTaskClient.bind(channel, local.bind(channel, catalogs, accessors)),
                Math.min(maxConcurrent, stageConcurrency)));
    }
}
