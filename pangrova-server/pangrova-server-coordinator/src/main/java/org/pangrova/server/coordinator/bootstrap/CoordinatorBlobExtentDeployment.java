package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.metadata.LanceBlobExtentQualification;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** Existing trusted release verifier; explicit optional profile, rechecked before each owner dispatch. */
record CoordinatorBlobExtentDeployment(Path key, Path release, Path coordinator, boolean retirementEnabled) {
    private static final String RETIREMENT = "--lance-blob-extent-retire-homogeneous-writers";

    static Optional<CoordinatorBlobExtentDeployment> load(String[] args, Path coordinator) {
        var key = VerifiedRoleDeployment.argument(args, "--lance-blob-extent-trust-key");
        var release = VerifiedRoleDeployment.argument(args, "--lance-blob-extent-release");
        boolean retirement = retirementAttested(args);
        if (key.isEmpty() && release.isEmpty() && !retirement) return Optional.empty();
        if (key.isEmpty() || release.isEmpty()) {
            throw new IllegalArgumentException(
                    "Original Blob extent requires independent signed release and trust key");
        }
        var deployment = new CoordinatorBlobExtentDeployment(key.orElseThrow(), release.orElseThrow(),
                coordinator, retirement);
        deployment.current();
        return Optional.of(deployment);
    }

    /** Explicit deployment prerequisite, not evidence of the versions of other live processes. */
    private static boolean retirementAttested(String[] args) {
        boolean enabled = false;
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith(RETIREMENT + "=")) {
                throw new IllegalArgumentException("Extent retirement attestation requires separate true");
            }
            if (!RETIREMENT.equals(args[i])) continue;
            if (enabled || i + 1 == args.length || !"true".equals(args[++i])) {
                throw new IllegalArgumentException("Extent retirement requires one explicit true attestation");
            }
            enabled = true;
        }
        return enabled;
    }

    LanceBlobExtentQualification current() {
        try {
            var verified = VerifiedRoleDeployment.verifiedBlobExtent(key, release, coordinator);
            var acceptance = verified.acceptance();
            if (acceptance.cohorts().size() != 1) {
                throw new IllegalArgumentException("Original Blob extent requires exactly one signed source cohort");
            }
            return new LanceBlobExtentQualification(acceptance.acceptanceSha256(),
                    verified.observedArtifacts().inventorySha256(), acceptance.cohorts().iterator().next(),
                    retirementEnabled);
        } catch (IOException | GeneralSecurityException | IllegalArgumentException invalid) {
            throw new IllegalStateException("No current independently qualified original Blob extent release", invalid);
        }
    }
}
