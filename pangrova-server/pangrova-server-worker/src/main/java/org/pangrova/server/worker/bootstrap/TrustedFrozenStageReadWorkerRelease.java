package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.storage.FrozenStageReadQualification;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.bootstrap.ownership.WorkerFrozenStageReadDeployment;

import java.util.Objects;

/** Explicit startup bridge for this role only. Loading ordinary FILE preparation does not install it. */
@Internal
public final class TrustedFrozenStageReadWorkerRelease {
    private TrustedFrozenStageReadWorkerRelease() {}

    /** Installs the independently signed proof and the original Worker-owned resources. */
    public static void install(TrustedReleaseEvidence.VerifiedRole verified, WorkerBootstrap bootstrap,
            WorkerFrozenStageReadDeployment.Factory factory, int maxConcurrent) {
        Objects.requireNonNull(verified);
        var proof = new FrozenStageReadQualification(verified.frozenStageReadBackendSha256(),
                verified.acceptance().acceptanceSha256(), verified.observedArtifacts().inventorySha256());
        bootstrap.installQualifiedFrozenStageRead(new WorkerFrozenStageReadDeployment(proof, factory, maxConcurrent));
    }
}
