package org.pangrova.server.worker.bootstrap;

import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedDatasetDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** The standalone Worker installs only independently accepted private OSS read roles. */
final class OssDatasetReleaseDeployment {
    private static final String COORDINATOR = "--dataset-coordinator-artifact";

    private OssDatasetReleaseDeployment() {}

    record Roles(Optional<VerifiedRole> lanceSelected, Optional<VerifiedRole> paimonLogical,
            Optional<VerifiedRole> retainedBlob) {}

    static Roles load(String[] args) throws IOException, GeneralSecurityException, URISyntaxException {
        var trust = VerifiedDatasetDeployment.argument(args, VerifiedDatasetDeployment.KEY);
        var manifest = VerifiedDatasetDeployment.argument(args, VerifiedDatasetDeployment.MANIFEST);
        var coordinator = VerifiedDatasetDeployment.argument(args, COORDINATOR);
        if (trust.isEmpty() && manifest.isEmpty() && coordinator.isEmpty()) {
            return new Roles(Optional.empty(), Optional.empty(), Optional.empty());
        }
        if (trust.isEmpty() || manifest.isEmpty() || coordinator.isEmpty()) {
            throw new IllegalArgumentException(
                    "Private OSS reads require a public key, manifest and Coordinator artifact");
        }
        return verify(trust.orElseThrow(), manifest.orElseThrow(), coordinator.orElseThrow(),
                VerifiedDatasetDeployment.runningArtifact(PangrovaWorkerMain.class));
    }

    static Roles verify(Path key, Path manifest, Path coordinator, Path runningWorker)
            throws IOException, GeneralSecurityException {
        var roles = VerifiedDatasetDeployment.verify(key, manifest, coordinator, Optional.of(runningWorker));
        return new Roles(Optional.ofNullable(roles.get(TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.PAIMON_OSS_LOGICAL_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.OSS_RETAINED_BLOB_READ)));
    }
}
