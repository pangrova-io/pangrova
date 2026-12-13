package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.bootstrap.ownership.WorkerLanceFinalizationDeployment;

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

    void install(WorkerBootstrap bootstrap) {
        release.install(bootstrap, deployment);
    }
}
