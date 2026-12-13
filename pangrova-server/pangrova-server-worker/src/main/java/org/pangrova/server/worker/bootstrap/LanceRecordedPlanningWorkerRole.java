package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.bootstrap.ownership.WorkerLanceRecordedPlanningDeployment;
import org.pangrova.worker.catalog.CompactionStageChannel;
import org.pangrova.worker.catalog.LanceRecordedPlanningSourceClient;

import java.security.cert.X509Certificate;
import java.util.Objects;
import java.util.function.Consumer;

/** Trusted deployment inputs for the original, read-only Lance compaction planner. */
@Internal
public record LanceRecordedPlanningWorkerRole(TrustedLanceRecordedPlanningWorkerRelease release,
        WorkerLanceRecordedPlanningDeployment.Authority authority,
        Consumer<X509Certificate> authenticateCoordinator, Runnable requireLiveRegistration) {
    public LanceRecordedPlanningWorkerRole {
        Objects.requireNonNull(release);
        Objects.requireNonNull(authority);
        Objects.requireNonNull(authenticateCoordinator);
        Objects.requireNonNull(requireLiveRegistration);
    }

    void install(WorkerBootstrap bootstrap, CompactionStageChannel channel, int concurrent) {
        var original = new LanceRecordedPlanningSourceClient(channel, authenticateCoordinator,
                requireLiveRegistration);
        release.install(bootstrap, new WorkerLanceRecordedPlanningDeployment(release.qualification(),
                authority, original, concurrent));
    }
}
