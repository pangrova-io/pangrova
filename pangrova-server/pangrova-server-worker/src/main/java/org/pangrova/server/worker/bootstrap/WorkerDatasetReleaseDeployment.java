package org.pangrova.server.worker.bootstrap;

import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedDatasetDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** The standalone Worker installs independently qualified Dataset roles. */
final class WorkerDatasetReleaseDeployment {
    private static final String COORDINATOR = "--dataset-coordinator-artifact";

    private WorkerDatasetReleaseDeployment() {}

    record Roles(Optional<VerifiedRole> lanceSelected, Optional<VerifiedRole> paimonLogical,
            Optional<VerifiedRole> retainedBlob, Optional<VerifiedDatasetDeployment.ScalarPublication> scalar,
            Optional<VerifiedRole> scalarRead,
            Optional<VerifiedDatasetDeployment.SearchPublication> search, Optional<VerifiedRole> searchRead,
            Optional<VerifiedRole> paimonSnapshotHistory, Optional<VerifiedRole> icebergEqualityRead,
            Optional<VerifiedRole> icebergMixedRead, Optional<VerifiedRole> publicBlobFlight) {
        Roles {
            java.util.Objects.requireNonNull(paimonSnapshotHistory);
            java.util.Objects.requireNonNull(icebergEqualityRead);
            java.util.Objects.requireNonNull(icebergMixedRead);
            java.util.Objects.requireNonNull(publicBlobFlight);
            scalarRead.ifPresent(VerifiedDatasetDeployment::scalarReadWorkerId);
        }

        Roles(Optional<VerifiedRole> lanceSelected, Optional<VerifiedRole> paimonLogical,
                Optional<VerifiedRole> retainedBlob, Optional<VerifiedDatasetDeployment.ScalarPublication> scalar,
                Optional<VerifiedRole> scalarRead, Optional<VerifiedDatasetDeployment.SearchPublication> search,
                Optional<VerifiedRole> searchRead) {
            this(lanceSelected, paimonLogical, retainedBlob, scalar, scalarRead, search, searchRead,
                    Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        }

        TrustedOfficialIndexWorkerRelease indexRoles(String workerId) {
            return new TrustedOfficialIndexWorkerRelease(
                    search.map(VerifiedDatasetDeployment.SearchPublication::producer)
                            .filter(role -> VerifiedDatasetDeployment.searchWorkerId(role).equals(workerId)),
                    search.map(VerifiedDatasetDeployment.SearchPublication::observer)
                            .filter(role -> VerifiedDatasetDeployment.searchWorkerId(role).equals(workerId)),
                    searchRead.filter(role -> VerifiedDatasetDeployment.searchWorkerId(role).equals(workerId)),
                    scalar.map(pair -> pair.forWorker(workerId)),
                    scalarRead.filter(proof -> VerifiedDatasetDeployment.scalarReadWorkerId(proof).equals(workerId)));
        }
    }

    static Roles load(String[] args) throws IOException, GeneralSecurityException, URISyntaxException {
        var trust = VerifiedDatasetDeployment.argument(args, VerifiedDatasetDeployment.KEY);
        var manifest = VerifiedDatasetDeployment.argument(args, VerifiedDatasetDeployment.MANIFEST);
        var coordinator = VerifiedDatasetDeployment.argument(args, COORDINATOR);
        if (trust.isEmpty() && manifest.isEmpty() && coordinator.isEmpty()) {
            return new Roles(Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                    Optional.empty(), Optional.empty(), Optional.empty());
        }
        if (trust.isEmpty() || manifest.isEmpty() || coordinator.isEmpty()) {
            throw new IllegalArgumentException(
                    "Dataset roles require a public key, manifest and Coordinator artifact");
        }
        return verify(trust.orElseThrow(), manifest.orElseThrow(), coordinator.orElseThrow(),
                VerifiedDatasetDeployment.runningArtifact(PangrovaWorkerMain.class));
    }

    static Roles verify(Path key, Path manifest, Path coordinator, Path runningWorker)
            throws IOException, GeneralSecurityException {
        var roles = VerifiedDatasetDeployment.verify(key, manifest, coordinator, Optional.of(runningWorker));
        return new Roles(Optional.ofNullable(roles.get(TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.PAIMON_OSS_LOGICAL_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.OSS_RETAINED_BLOB_READ)),
                VerifiedDatasetDeployment.scalarPublication(roles),
                Optional.ofNullable(roles.get(TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ)),
                VerifiedDatasetDeployment.searchPublication(roles),
                Optional.ofNullable(roles.get(TrustedReleaseRole.OFFICIAL_INDEX_SELECTED_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.PAIMON_SNAPSHOT_HISTORY)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.ICEBERG_RETAINED_EQUALITY_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.ICEBERG_RETAINED_MIXED_READ)),
                VerifiedDatasetDeployment.blobFlight(roles));
    }
}
