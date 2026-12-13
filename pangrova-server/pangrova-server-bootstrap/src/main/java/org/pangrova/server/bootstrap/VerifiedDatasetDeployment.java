package org.pangrova.server.bootstrap;

import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Strict operator-provisioned Dataset evidence shared by Coordinator and Worker startup. */
public final class VerifiedDatasetDeployment {
    public static final String KEY = "--dataset-trust-key";
    public static final String MANIFEST = "--dataset-release";
    private static final Set<TrustedReleaseRole> ROLES = Set.of(TrustedReleaseRole.DATASET_PHYSICAL_VECTOR,
            TrustedReleaseRole.DATASET_TERMINAL_EXPORT, TrustedReleaseRole.DATASET_COMPUTE_EXPORT,
            TrustedReleaseRole.DATASET_PUBLIC_MATERIALIZED, TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ,
            TrustedReleaseRole.PAIMON_OSS_LOGICAL_READ);

    private VerifiedDatasetDeployment() {}

    public static Path runningArtifact(Class<?> entry) throws URISyntaxException, IOException {
        return VerifiedRoleDeployment.runningArtifact(entry);
    }

    public static Optional<Path> argument(String[] args, String option) {
        return VerifiedRoleDeployment.argument(args, option);
    }

    public static Map<TrustedReleaseRole, VerifiedRole> verify(Path key, Path manifest, Path coordinator,
            Optional<Path> runningWorker) throws IOException, GeneralSecurityException {
        return VerifiedRoleDeployment.verify(key, manifest, coordinator, runningWorker, ROLES);
    }
}
