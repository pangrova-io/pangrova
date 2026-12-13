package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.bootstrap.ownership.WorkerLanceFinalizationDeployment;
import org.pangrova.worker.catalog.CompactionStageChannel;
import org.pangrova.worker.catalog.LanceFinalizationTaskClient;

import java.util.Objects;

/** One explicitly installed final publication or independent observation role, never both. */
@Internal
public record LanceFinalizationWorkerRole(TrustedLanceFinalizationWorkerRelease release,
        WorkerLanceFinalizationDeployment deployment) {
    public LanceFinalizationWorkerRole {
        Objects.requireNonNull(release);
        Objects.requireNonNull(deployment);
        if (!release.qualification().equals(deployment.qualification())) {
            throw new IllegalArgumentException("Finalization Worker role does not match the deployed release");
        }
    }

    void install(WorkerBootstrap bootstrap, CompactionStageChannel channel, int stageConcurrency) {
        release.install(bootstrap, new WorkerLanceFinalizationDeployment(deployment.qualification(),
                deployment.authority(), LanceFinalizationTaskClient.bind(channel, deployment.original()),
                Math.min(deployment.maxConcurrent(), stageConcurrency)));
    }
}
