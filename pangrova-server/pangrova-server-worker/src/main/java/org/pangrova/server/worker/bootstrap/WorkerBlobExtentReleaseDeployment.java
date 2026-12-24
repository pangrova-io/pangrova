package org.pangrova.server.worker.bootstrap;

import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** Standalone original signed ABI49 extent source role, independently verified before Worker registration. */
final class WorkerBlobExtentReleaseDeployment {
    private static final String TRUST = "--lance-blob-extent-trust-key";
    private static final String RELEASE = "--lance-blob-extent-release";
    private static final String COORDINATOR = "--lance-blob-extent-coordinator-artifact";

    private WorkerBlobExtentReleaseDeployment() {}

    static Optional<ExtentEnrollment> load(String[] args, Path runningWorker)
            throws IOException, GeneralSecurityException {
        // Do not borrow the generic Dataset deployment flag; typed private peers may have no Flight role.
        var key = VerifiedRoleDeployment.argument(args, TRUST);
        var manifest = VerifiedRoleDeployment.argument(args, RELEASE);
        var coordinator = VerifiedRoleDeployment.argument(args, COORDINATOR);
        if (key.isEmpty() && manifest.isEmpty() && coordinator.isEmpty()) return Optional.empty();
        if (key.isEmpty() || manifest.isEmpty() || coordinator.isEmpty()) {
            throw new IllegalArgumentException("Original Blob extent requires three explicit deployment paths");
        }
        var verified = VerifiedRoleDeployment.verifiedBlobExtent(key.orElseThrow(), manifest.orElseThrow(),
                coordinator.orElseThrow(), Optional.of(runningWorker));
        var acceptance = verified.acceptance();
        if (acceptance.role() != TrustedReleaseRole.LANCE_BLOB_EXTENT_PACK || acceptance.cohorts().size() != 1) {
            throw new IllegalArgumentException("Expected one independently signed ABI49 Blob extent source");
        }
        return Optional.of(new ExtentEnrollment(acceptance.acceptanceSha256(),
                verified.observedArtifacts().inventorySha256(), acceptance.cohorts().iterator().next()));
    }
}
