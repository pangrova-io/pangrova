package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.metadata.LanceBlobExtentQualification;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** Existing trusted release verifier; explicit optional profile, rechecked before each owner dispatch. */
record CoordinatorBlobExtentDeployment(Path key, Path release, Path coordinator) {
    static Optional<CoordinatorBlobExtentDeployment> load(String[] args, Path coordinator) {
        var key = VerifiedRoleDeployment.argument(args, "--lance-blob-extent-trust-key");
        var release = VerifiedRoleDeployment.argument(args, "--lance-blob-extent-release");
        if (key.isEmpty() && release.isEmpty()) return Optional.empty();
        if (key.isEmpty() || release.isEmpty()) {
            throw new IllegalArgumentException(
                    "Original Blob extent requires independent signed release and trust key");
        }
        var deployment = new CoordinatorBlobExtentDeployment(key.orElseThrow(), release.orElseThrow(), coordinator);
        deployment.current();
        return Optional.of(deployment);
    }

    LanceBlobExtentQualification current() {
        try {
            var verified = VerifiedRoleDeployment.verifiedBlobExtent(key, release, coordinator);
            var acceptance = verified.acceptance();
            if (acceptance.cohorts().size() != 1) {
                throw new IllegalArgumentException("Original Blob extent requires exactly one signed source cohort");
            }
            return new LanceBlobExtentQualification(acceptance.acceptanceSha256(),
                    verified.observedArtifacts().inventorySha256(), acceptance.cohorts().iterator().next());
        } catch (IOException | GeneralSecurityException | IllegalArgumentException invalid) {
            throw new IllegalStateException("No current independently qualified original Blob extent release", invalid);
        }
    }
}
