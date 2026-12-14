package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceFinalizationQualification;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.bootstrap.ownership.WorkerLanceFinalizationDeployment;

import java.util.Objects;

/** Offline acceptance projection. Runtime flags and installation of an ordinary stage are never evidence. */
@Internal
public record TrustedLanceFinalizationWorkerRelease(TrustedReleaseEvidence.VerifiedRole verified) {
    public TrustedLanceFinalizationWorkerRelease {
        Objects.requireNonNull(verified);
        qualificationOf(verified);
    }

    /** Installs the matching already verified release role, with the original deployment's resolver. */
    public void install(WorkerBootstrap bootstrap, WorkerLanceFinalizationDeployment deployment) {
        if (!qualificationOf(verified).equals(deployment.qualification())) {
            throw new IllegalArgumentException("Lance finalization runtime differs from its verified release role");
        }
        bootstrap.installQualifiedLanceFinalization(deployment);
    }

    /** Typed role for composing the exact Native Worker host. */
    public LanceFinalizationQualification qualification() {
        return qualificationOf(verified);
    }

    private static LanceFinalizationQualification qualificationOf(TrustedReleaseEvidence.VerifiedRole proof) {
        var acceptance = proof.acceptance();
        var role = switch (acceptance.role()) {
            case LANCE_COMPACT_FINAL_PRODUCER -> LanceFinalizationRole.PRODUCER;
            case LANCE_COMPACT_FINAL_OBSERVER -> LanceFinalizationRole.OBSERVER;
            default -> throw new IllegalArgumentException("Expected an independently verified Lance finalization role");
        };
        return LanceFinalizationQualification.fromVerifiedCohorts(role, acceptance.cohorts(),
                acceptance.acceptanceSha256(), proof.observedArtifacts().inventorySha256());
    }
}
