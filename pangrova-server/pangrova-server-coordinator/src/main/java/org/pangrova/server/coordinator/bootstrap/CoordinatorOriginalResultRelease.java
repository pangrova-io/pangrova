package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** Independent acceptance applies only to the actual installed Remote result Workers. */
record CoordinatorOriginalResultRelease(VerifiedRole proof) {

    CoordinatorOriginalResultRelease {
        if (proof.acceptance().role() != TrustedReleaseRole.REMOTE_ORIGINAL_RESULT_CONTINUATION) {
            throw new IllegalArgumentException("Expected independent original Remote result acceptance");
        }
    }

    static Optional<CoordinatorOriginalResultRelease> load(String[] args, Path coordinator)
            throws IOException, GeneralSecurityException {
        var trust = VerifiedRoleDeployment.argument(args, "--original-result-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--original-result-release");
        if (trust.isEmpty() && manifest.isEmpty()) return Optional.empty();
        if (trust.isEmpty() || manifest.isEmpty()) {
            throw new IllegalArgumentException("Original result continuation requires explicit independent evidence");
        }
        return Optional.of(new CoordinatorOriginalResultRelease(VerifiedRoleDeployment
                .verifiedOriginalResultContinuation(trust.orElseThrow(), manifest.orElseThrow(), coordinator)));
    }

    String providerId() {
        return proof.acceptance().cohorts().iterator().next().substring("REMOTE:ORIGINAL_OUTPUT_V1:".length());
    }

    boolean supports(WorkerInfo worker) {
        var remote = worker.shuffleDeployment();
        return worker.workerExecutionIdentity() != null && worker.resultServerPort() > 0
                && remote != null && "REMOTE".equals(remote.mode()) && providerId().equals(remote.provider())
                && worker.capabilityInventory() != null
                && Sha256Digests.matchesSha256(worker.capabilityInventory().toByteArray(),
                        proof.observedArtifacts().inventorySha256());
    }
}
