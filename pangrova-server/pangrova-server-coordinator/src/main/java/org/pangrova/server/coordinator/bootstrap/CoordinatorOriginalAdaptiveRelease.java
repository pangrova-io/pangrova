package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Objects;
import java.util.Optional;

/** Separate evidence for the compute continuation, paired with the same qualified output deployment. */
record CoordinatorOriginalAdaptiveRelease(VerifiedRole proof, CoordinatorOriginalResultRelease output) {
    private static final String COHORT_PREFIX = "REMOTE:ORIGINAL_UNISSUED_COMPUTE_V1:";

    CoordinatorOriginalAdaptiveRelease {
        Objects.requireNonNull(proof, "independent compute evidence");
        Objects.requireNonNull(output, "same-release output continuation");
        var result = output.proof();
        if (proof.acceptance().role() != TrustedReleaseRole.REMOTE_ORIGINAL_ADAPTIVE_CONTINUATION
                || !proof.acceptance().release().equals(result.acceptance().release())
                || !proof.observedArtifacts().equals(result.observedArtifacts())
                || !proof.acceptance().cohorts().equals(java.util.Set.of(COHORT_PREFIX + output.providerId()))) {
            throw new IllegalArgumentException(
                    "Compute continuation must match the qualified original output deployment");
        }
    }

    static Optional<CoordinatorOriginalAdaptiveRelease> load(String[] args, Path coordinator,
            Optional<CoordinatorOriginalResultRelease> output) throws IOException, GeneralSecurityException {
        var trust = VerifiedRoleDeployment.argument(args, "--original-adaptive-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--original-adaptive-release");
        if (trust.isEmpty() && manifest.isEmpty()) {
            return Optional.empty();
        }
        if (trust.isEmpty() || manifest.isEmpty() || output.isEmpty()) {
            throw new IllegalArgumentException(
                    "Compute continuation requires independent evidence and qualified output");
        }
        var proof = VerifiedRoleDeployment.verifiedOriginalAdaptiveContinuation(
                trust.orElseThrow(), manifest.orElseThrow(), coordinator);
        return Optional.of(new CoordinatorOriginalAdaptiveRelease(proof, output.orElseThrow()));
    }

    boolean supports(WorkerInfo worker) {
        // The matched artifact inventory and the REMOTE provider do not themselves grant Shuffle write authority.
        return output.supports(worker);
    }
}
