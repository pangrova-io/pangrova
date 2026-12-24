package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.server.bootstrap.VerifiedDatasetDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** Boot-time owner of independently signed Dataset grants. Ordinary configuration never supplies trust. */
final class DatasetReleaseDeployment {
    private DatasetReleaseDeployment() {}

    static TrustedDatasetRelease load(String[] args) throws IOException, GeneralSecurityException, URISyntaxException {
        var trust = VerifiedDatasetDeployment.argument(args, VerifiedDatasetDeployment.KEY);
        var manifest = VerifiedDatasetDeployment.argument(args, VerifiedDatasetDeployment.MANIFEST);
        if (trust.isEmpty() && manifest.isEmpty()) return TrustedDatasetRelease.unavailable();
        if (trust.isEmpty() || manifest.isEmpty()) {
            throw new IllegalArgumentException("Dataset deployment requires a separate public key and manifest");
        }
        return verify(trust.orElseThrow(), manifest.orElseThrow(),
                VerifiedDatasetDeployment.runningArtifact(PangrovaCoordinatorMain.class));
    }

    static Optional<org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole> loadBlobFlight(
            String[] args, Path coordinator, TrustedDatasetRelease admitted)
            throws IOException, GeneralSecurityException {
        var trust = VerifiedDatasetDeployment.argument(args, VerifiedDatasetDeployment.KEY);
        var manifest = VerifiedDatasetDeployment.argument(args, VerifiedDatasetDeployment.MANIFEST);
        if (trust.isEmpty() && manifest.isEmpty()) return Optional.empty();
        if (trust.isEmpty() || manifest.isEmpty()) {
            throw new IllegalArgumentException("Dataset Blob Flight requires the signed Dataset role manifest");
        }
        var roles = VerifiedDatasetDeployment.verify(trust.orElseThrow(), manifest.orElseThrow(),
                coordinator, Optional.empty());
        return VerifiedDatasetDeployment.blobFlight(roles).map(proof -> {
            var rest = admitted.publicS3BlobRead().orElseThrow();
            var singleton = admitted.physicalSingleton().orElseThrow();
            if (!rest.acceptance().equals(roles.get(TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_READ).acceptance())
                    || !singleton.acceptance().equals(
                            roles.get(TrustedReleaseRole.DATASET_PHYSICAL_SINGLETON).acceptance())
                    || !rest.observedArtifacts().equals(proof.observedArtifacts())
                    || !singleton.observedArtifacts().equals(proof.observedArtifacts())) {
                throw new IllegalStateException("Dataset release changed while enrolling Blob Flight");
            }
            return proof;
        });
    }

    static Optional<org.pangrova.protocol.catalog.LanceOssTensorReadQualification> loadOssTensor(
            String[] args, Path coordinator, TrustedDatasetRelease admitted)
            throws IOException, GeneralSecurityException {
        var trust = VerifiedDatasetDeployment.argument(args, VerifiedDatasetDeployment.KEY);
        var manifest = VerifiedDatasetDeployment.argument(args, VerifiedDatasetDeployment.MANIFEST);
        if (trust.isEmpty() && manifest.isEmpty()) return Optional.empty();
        if (trust.isEmpty() || manifest.isEmpty()) {
            throw new IllegalArgumentException("Public OSS tensor requires its signed Dataset role manifest");
        }
        var roles = VerifiedDatasetDeployment.verify(trust.orElseThrow(), manifest.orElseThrow(),
                coordinator, Optional.empty());
        return VerifiedDatasetDeployment.ossPublicTensor(roles).map(proof -> {
            var selected = admitted.selectedOssPartition().orElseThrow();
            var current = roles.get(TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ);
            if (!selected.acceptance().equals(current.acceptance())
                    || !selected.observedArtifacts().equals(current.observedArtifacts())) {
                throw new IllegalStateException("Selected OSS release changed while enrolling public tensor");
            }
            return new org.pangrova.protocol.catalog.LanceOssTensorReadQualification(
                    proof.acceptance().cohorts(), proof.acceptance().acceptanceSha256(),
                    proof.observedArtifacts().inventorySha256(),
                    CoordinatorBootstrap.lanceOssSelectedPartitionProof(selected));
        });
    }

    static TrustedDatasetRelease verify(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        var roles = VerifiedDatasetDeployment.verify(key, manifest, coordinator, Optional.empty());
        return new TrustedDatasetRelease(Optional.ofNullable(roles.get(TrustedReleaseRole.DATASET_PHYSICAL_VECTOR)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.DATASET_TERMINAL_EXPORT)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.DATASET_COMPUTE_EXPORT)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.DATASET_PUBLIC_MATERIALIZED)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.PAIMON_OSS_LOGICAL_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.OSS_RETAINED_BLOB_READ)),
                VerifiedDatasetDeployment.scalarPublication(roles),
                Optional.ofNullable(roles.get(TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ)),
                VerifiedDatasetDeployment.searchPublication(roles),
                Optional.ofNullable(roles.get(TrustedReleaseRole.OFFICIAL_INDEX_SELECTED_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.PAIMON_SNAPSHOT_HISTORY)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.ICEBERG_RETAINED_EQUALITY_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.ICEBERG_RETAINED_MIXED_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.PAIMON_V161_OSS_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.LANCE_V241_OSS_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.DATASET_PHYSICAL_SINGLETON)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.DATASET_SINGLETON_TERMINAL_EXPORT)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_READ)),
                VerifiedDatasetDeployment.ossPublicBlob(roles, false),
                VerifiedDatasetDeployment.ossPublicBlob(roles, true),
                Optional.ofNullable(roles.get(TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED)));
    }
}
