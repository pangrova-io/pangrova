package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceRecordedPlanningQualification;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.bootstrap.ownership.WorkerLanceRecordedPlanningDeployment;

import java.util.Objects;

/** Projects the independently verified planning role; producer and observer evidence cannot install it. */
@Internal
public record TrustedLanceRecordedPlanningWorkerRelease(TrustedReleaseEvidence.VerifiedRole verified) {
    public TrustedLanceRecordedPlanningWorkerRelease {
        Objects.requireNonNull(verified);
        qualificationOf(verified);
    }

    /** Installs the original authenticated planner before the Worker can register. */
    public void install(WorkerBootstrap bootstrap, WorkerLanceRecordedPlanningDeployment deployment) {
        if (!qualificationOf(verified).equals(deployment.qualification())) {
            throw new IllegalArgumentException("Lance planner differs from its verified release");
        }
        bootstrap.installQualifiedLanceRecordedPlanning(deployment);
    }

    /** Same-release evidence for explicit Native planning installation. */
    public LanceRecordedPlanningQualification qualification() {
        return qualificationOf(verified);
    }

    private static LanceRecordedPlanningQualification qualificationOf(TrustedReleaseEvidence.VerifiedRole proof) {
        var acceptance = proof.acceptance();
        if (acceptance.role() != TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER) {
            throw new IllegalArgumentException("Expected independently verified Lance recorded planning role");
        }
        return LanceRecordedPlanningQualification.fromVerifiedCohorts(acceptance.cohorts(),
                acceptance.acceptanceSha256(), proof.observedArtifacts().inventorySha256());
    }
}
