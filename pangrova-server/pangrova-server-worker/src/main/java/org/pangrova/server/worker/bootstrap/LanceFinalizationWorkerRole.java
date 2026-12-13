package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.bootstrap.ownership.WorkerLanceFinalizationDeployment;
import org.pangrova.worker.catalog.CompactionStageChannel;
import org.pangrova.worker.catalog.LanceFinalizationTaskClient;

import java.util.Objects;
import java.util.function.BiFunction;

/** One explicitly installed final publication or independent observation role, never both. */
@Internal
public record LanceFinalizationWorkerRole(TrustedLanceFinalizationWorkerRelease release,
        BiFunction<SourceCatalogDeclaration, String, ManagedSourceCatalog> authority,
        LanceFinalizationTaskClient.LocalResolver local, int maxConcurrent) {
    public LanceFinalizationWorkerRole {
        Objects.requireNonNull(release);
        Objects.requireNonNull(authority);
        Objects.requireNonNull(local);
        if (maxConcurrent <= 0) {
            throw new IllegalArgumentException("Expected bounded Lance finalization concurrency");
        }
    }

    void install(WorkerBootstrap bootstrap, CompactionStageChannel channel, int stageConcurrency) {
        release.install(bootstrap, new WorkerLanceFinalizationDeployment(release.qualification(),
                authority, LanceFinalizationTaskClient.bind(channel, local),
                Math.min(maxConcurrent, stageConcurrency)));
    }
}
