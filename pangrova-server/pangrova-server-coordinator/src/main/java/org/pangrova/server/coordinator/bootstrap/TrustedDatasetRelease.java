package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.coordinator.feature.DatasetPhysicalServingPolicy;
import org.pangrova.protocol.catalog.LanceOssSelectedReadQualification;
import org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Explicitly supplied, separately verified Dataset roles for the existing trusted deployment owner. */
@Internal
public record TrustedDatasetRelease(
        Optional<TrustedReleaseEvidence.VerifiedRole> physicalVector,
        Optional<TrustedReleaseEvidence.VerifiedRole> terminalExport,
        Optional<TrustedReleaseEvidence.VerifiedRole> computeExport,
        Optional<TrustedReleaseEvidence.VerifiedRole> publicMaterialized,
        Optional<TrustedReleaseEvidence.VerifiedRole> selectedOssPartition,
        Optional<TrustedReleaseEvidence.VerifiedRole> paimonOssLogicalRead,
        Optional<TrustedReleaseEvidence.VerifiedRole> retainedOssBlob,
        Optional<org.pangrova.server.bootstrap.VerifiedDatasetDeployment.ScalarPublication> scalarPublication,
        Optional<org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole> scalarRead,
        Optional<org.pangrova.server.bootstrap.VerifiedDatasetDeployment.SearchPublication> searchPublication,
        Optional<org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole> searchRead,
        Optional<TrustedReleaseEvidence.VerifiedRole> paimonSnapshotHistory,
        Optional<TrustedReleaseEvidence.VerifiedRole> icebergEqualityRead,
        Optional<TrustedReleaseEvidence.VerifiedRole> icebergMixedRead,
        Optional<TrustedReleaseEvidence.VerifiedRole> externalPaimonRead,
        Optional<TrustedReleaseEvidence.VerifiedRole> externalLanceRead,
        Optional<TrustedReleaseEvidence.VerifiedRole> physicalSingleton,
        Optional<TrustedReleaseEvidence.VerifiedRole> singletonTerminalExport,
        Optional<TrustedReleaseEvidence.VerifiedRole> publicS3BlobRead,
        Optional<TrustedReleaseEvidence.VerifiedRole> publicOssBlobRead,
        Optional<TrustedReleaseEvidence.VerifiedRole> publicOssBlobFlight,
        Optional<TrustedReleaseEvidence.VerifiedRole> typedMaterialized) {
    public TrustedDatasetRelease {
        Objects.requireNonNull(physicalVector);
        Objects.requireNonNull(physicalSingleton);
        Objects.requireNonNull(singletonTerminalExport);
        Objects.requireNonNull(publicS3BlobRead);
        Objects.requireNonNull(publicOssBlobRead);
        Objects.requireNonNull(publicOssBlobFlight);
        Objects.requireNonNull(typedMaterialized);
        // Carry signed evidence in the boot result; policy() still grants only the installed S3 transport.
        var ossBlobRoles = new java.util.EnumMap<TrustedReleaseRole, TrustedReleaseEvidence.VerifiedRole>(
                TrustedReleaseRole.class);
        retainedOssBlob.ifPresent(role -> ossBlobRoles.put(TrustedReleaseRole.OSS_RETAINED_BLOB_READ, role));
        publicOssBlobRead.ifPresent(role -> ossBlobRoles.put(TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_READ,
                role));
        publicOssBlobFlight.ifPresent(role -> ossBlobRoles.put(TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_FLIGHT,
                role));
        if (org.pangrova.server.bootstrap.VerifiedDatasetDeployment.ossPublicBlob(ossBlobRoles, true).isEmpty()) {
            org.pangrova.server.bootstrap.VerifiedDatasetDeployment.ossPublicBlob(ossBlobRoles, false);
        }
        Objects.requireNonNull(terminalExport);
        Objects.requireNonNull(computeExport);
        Objects.requireNonNull(publicMaterialized);
        Objects.requireNonNull(selectedOssPartition);
        Objects.requireNonNull(paimonOssLogicalRead);
        Objects.requireNonNull(paimonSnapshotHistory);
        Objects.requireNonNull(icebergEqualityRead);
        icebergEqualityRead.ifPresent(TrustedDatasetRelease::icebergEqualityQualification);
        Objects.requireNonNull(icebergMixedRead);
        Objects.requireNonNull(externalPaimonRead);
        Objects.requireNonNull(externalLanceRead);
        icebergMixedRead.ifPresent(TrustedDatasetRelease::icebergMixedQualification);
        paimonSnapshotHistory.ifPresent(CoordinatorBootstrap::paimonSnapshotHistoryProof);
        Objects.requireNonNull(scalarPublication);
        Objects.requireNonNull(searchPublication);
        searchRead.ifPresent(org.pangrova.server.bootstrap.VerifiedDatasetDeployment::searchWorkerId);
        scalarRead.ifPresent(org.pangrova.server.bootstrap.VerifiedDatasetDeployment::scalarReadWorkerId);
        retainedOssBlob.ifPresent(org.pangrova.server.bootstrap.VerifiedDatasetDeployment::retainedBlobWorkerId);
    }

    /** Earlier retained roles do not imply the independent Iceberg equality reader. */
    public TrustedDatasetRelease(Optional<TrustedReleaseEvidence.VerifiedRole> physicalVector,
            Optional<TrustedReleaseEvidence.VerifiedRole> terminalExport,
            Optional<TrustedReleaseEvidence.VerifiedRole> computeExport,
            Optional<TrustedReleaseEvidence.VerifiedRole> publicMaterialized,
            Optional<TrustedReleaseEvidence.VerifiedRole> selectedOssPartition,
            Optional<TrustedReleaseEvidence.VerifiedRole> paimonOssLogicalRead,
            Optional<TrustedReleaseEvidence.VerifiedRole> retainedOssBlob,
            Optional<org.pangrova.server.bootstrap.VerifiedDatasetDeployment.ScalarPublication> scalarPublication,
            Optional<TrustedReleaseEvidence.VerifiedRole> scalarRead,
            Optional<org.pangrova.server.bootstrap.VerifiedDatasetDeployment.SearchPublication> searchPublication,
            Optional<TrustedReleaseEvidence.VerifiedRole> searchRead,
            Optional<TrustedReleaseEvidence.VerifiedRole> paimonSnapshotHistory) {
        this(physicalVector, terminalExport, computeExport, publicMaterialized, selectedOssPartition,
                paimonOssLogicalRead, retainedOssBlob, scalarPublication, scalarRead, searchPublication, searchRead,
                paimonSnapshotHistory, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.empty());
    }

    Optional<org.pangrova.protocol.catalog.IcebergEqualityReadQualification> icebergEqualityPolicy(
            Stream<TrustedReleaseEvidence.VerifiedRole> otherRoles) {
        return icebergEqualityRead.map(verified -> {
            otherRoles.forEach(other -> requireSameCoordinatorRelease(verified, other));
            return icebergEqualityQualification(verified);
        });
    }

    private static org.pangrova.protocol.catalog.IcebergEqualityReadQualification icebergEqualityQualification(
            TrustedReleaseEvidence.VerifiedRole role) {
        var proof = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.icebergEqualityEvidence(role);
        return org.pangrova.protocol.catalog.IcebergEqualityReadQualification.v1(proof.acceptance().cohorts(),
                proof.acceptance().acceptanceSha256(), proof.observedArtifacts().inventorySha256());
    }

    Optional<org.pangrova.protocol.catalog.IcebergMixedReadQualification> icebergMixedPolicy(
            Stream<TrustedReleaseEvidence.VerifiedRole> otherRoles) {
        return icebergMixedRead.map(verified -> {
            otherRoles.forEach(other -> requireSameCoordinatorRelease(verified, other));
            icebergEqualityRead.ifPresent(other -> requireSameCoordinatorRelease(verified, other));
            return icebergMixedQualification(verified);
        });
    }

    private static org.pangrova.protocol.catalog.IcebergMixedReadQualification icebergMixedQualification(
            TrustedReleaseEvidence.VerifiedRole verified) {
        if (verified.acceptance().role() != TrustedReleaseRole.ICEBERG_RETAINED_MIXED_READ) {
            throw new IllegalArgumentException("Expected independent original Iceberg mixed READ acceptance");
        }
        return new org.pangrova.protocol.catalog.IcebergMixedReadQualification(verified.acceptance().cohorts(),
                verified.acceptance().acceptanceSha256(), verified.observedArtifacts().inventorySha256());
    }

    /** Previously installed Dataset roles do not imply the independent history role. */
    public TrustedDatasetRelease(Optional<TrustedReleaseEvidence.VerifiedRole> physicalVector,
            Optional<TrustedReleaseEvidence.VerifiedRole> terminalExport,
            Optional<TrustedReleaseEvidence.VerifiedRole> computeExport,
            Optional<TrustedReleaseEvidence.VerifiedRole> publicMaterialized,
            Optional<TrustedReleaseEvidence.VerifiedRole> selectedOssPartition,
            Optional<TrustedReleaseEvidence.VerifiedRole> paimonOssLogicalRead,
            Optional<TrustedReleaseEvidence.VerifiedRole> retainedOssBlob,
            Optional<org.pangrova.server.bootstrap.VerifiedDatasetDeployment.ScalarPublication> scalarPublication,
            Optional<TrustedReleaseEvidence.VerifiedRole> scalarRead,
            Optional<org.pangrova.server.bootstrap.VerifiedDatasetDeployment.SearchPublication> searchPublication,
            Optional<TrustedReleaseEvidence.VerifiedRole> searchRead) {
        this(physicalVector, terminalExport, computeExport, publicMaterialized, selectedOssPartition,
                paimonOssLogicalRead, retainedOssBlob, scalarPublication, scalarRead, searchPublication, searchRead,
                Optional.empty());
    }

    Optional<org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification> paimonSnapshotHistoryPolicy(
            Stream<TrustedReleaseEvidence.VerifiedRole> otherRoles) {
        return paimonSnapshotHistory.map(verified -> {
            otherRoles.forEach(other -> requireSameCoordinatorRelease(verified, other));
            return CoordinatorBootstrap.paimonSnapshotHistoryProof(verified);
        });
    }

    /** Existing proof construction never infers Paimon qualification from the Lance role. */
    public TrustedDatasetRelease(Optional<TrustedReleaseEvidence.VerifiedRole> physicalVector,
            Optional<TrustedReleaseEvidence.VerifiedRole> terminalExport,
            Optional<TrustedReleaseEvidence.VerifiedRole> computeExport,
            Optional<TrustedReleaseEvidence.VerifiedRole> publicMaterialized,
            Optional<TrustedReleaseEvidence.VerifiedRole> selectedOssPartition) {
        this(physicalVector, terminalExport, computeExport, publicMaterialized, selectedOssPartition,
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.empty());
    }

    /** Existing Dataset release roles do not imply qualification of OSS selected partitions. */
    public TrustedDatasetRelease(Optional<TrustedReleaseEvidence.VerifiedRole> physicalVector,
            Optional<TrustedReleaseEvidence.VerifiedRole> terminalExport,
            Optional<TrustedReleaseEvidence.VerifiedRole> computeExport,
            Optional<TrustedReleaseEvidence.VerifiedRole> publicMaterialized) {
        this(physicalVector, terminalExport, computeExport, publicMaterialized, Optional.empty());
    }

    /** Private same-release route; never contributes to the public Dataset serving policy. */
    Optional<LanceOssSelectedReadQualification> selectedOssPolicy(
            Stream<TrustedReleaseEvidence.VerifiedRole> otherRoles) {
        return selectedOssPartition.map(verified -> {
            var proof = CoordinatorBootstrap.lanceOssSelectedPartitionProof(verified);
            otherRoles.forEach(other -> requireSameCoordinatorRelease(verified, other));
            return proof;
        });
    }

    /** Separate private fixed-PK logical read; never enables public Dataset serving. */
    Optional<PaimonOssLogicalReadQualification> paimonOssPolicy(
            Stream<TrustedReleaseEvidence.VerifiedRole> otherRoles) {
        return paimonOssLogicalRead.map(verified -> {
            var qualification = CoordinatorBootstrap.paimonOssLogicalReadProof(verified);
            otherRoles.forEach(other -> requireSameCoordinatorRelease(verified, other));
            return qualification;
        });
    }

    Optional<TrustedReleaseEvidence.VerifiedRole> retainedBlobPolicy(
            Stream<TrustedReleaseEvidence.VerifiedRole> otherRoles) {
        otherRoles.forEach(other -> {
            searchRead.ifPresent(proof -> requireSameCoordinatorRelease(proof, other));
            searchPublication.ifPresent(pair -> requireSameCoordinatorRelease(pair.producer(), other));
            scalarRead.ifPresent(proof -> requireSameCoordinatorRelease(proof, other));
            retainedOssBlob.ifPresent(proof -> requireSameCoordinatorRelease(proof, other));
            scalarPublication.ifPresent(pair -> requireSameCoordinatorRelease(pair.producer(), other));
        });
        return retainedOssBlob;
    }

    /** Ordinary startup carries no positive release evidence. */
    public static TrustedDatasetRelease unavailable() {
        return new TrustedDatasetRelease(Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    /** Uses the original independent role-specific factories; no role qualifies any other role. */
    Optional<DatasetPhysicalServingPolicy> policy(
            Optional<TrustedReleaseEvidence.VerifiedRole> synchronousAcceptance) {
        Objects.requireNonNull(synchronousAcceptance);
        var proofs = List.of(physicalVector, physicalSingleton, singletonTerminalExport, terminalExport,
                        computeExport, publicMaterialized, publicS3BlobRead, typedMaterialized)
                .stream()
                .flatMap(Optional::stream).toList();
        if (proofs.isEmpty()) return Optional.empty();
        var first = proofs.get(0);
        String artifact = first.observedArtifacts().coordinatorSha256();
        proofs.forEach(proof -> requireSameCoordinatorRelease(first, proof));
        synchronousAcceptance.ifPresent(proof -> requireSameCoordinatorRelease(first, proof));
        var policy = physicalVector.map(proof -> DatasetPhysicalServingPolicy.forQualifiedRelease(artifact,
                qualification(proof, TrustedReleaseRole.DATASET_PHYSICAL_VECTOR)))
                .orElseGet(DatasetPhysicalServingPolicy::unavailable);
        if (physicalSingleton.isPresent()) {
            policy = policy.withQualifiedSingleton(artifact, qualification(physicalSingleton.orElseThrow(),
                    TrustedReleaseRole.DATASET_PHYSICAL_SINGLETON));
        }
        if (singletonTerminalExport.isPresent()) {
            policy = policy.withQualifiedSingletonTerminalExport(artifact, qualification(
                    singletonTerminalExport.orElseThrow(), TrustedReleaseRole.DATASET_SINGLETON_TERMINAL_EXPORT));
        }
        if (terminalExport.isPresent()) {
            policy = policy.withQualifiedTerminalExport(artifact, qualification(terminalExport.orElseThrow(),
                    TrustedReleaseRole.DATASET_TERMINAL_EXPORT));
        }
        if (computeExport.isPresent()) {
            policy = policy.withQualifiedComputeExport(artifact, qualification(computeExport.orElseThrow(),
                    TrustedReleaseRole.DATASET_COMPUTE_EXPORT));
        }
        if (publicMaterialized.isPresent()) {
            policy = policy.withQualifiedPublicMaterialized(artifact, qualification(publicMaterialized.orElseThrow(),
                    TrustedReleaseRole.DATASET_PUBLIC_MATERIALIZED));
        }
        if (publicS3BlobRead.isPresent()) {
            policy = policy.withQualifiedPublicS3BlobRead(artifact, qualification(publicS3BlobRead.orElseThrow(),
                    TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_READ));
        }
        if (typedMaterialized.isPresent()) {
            policy = policy.withQualifiedTypedMaterialized(artifact, qualification(typedMaterialized.orElseThrow(),
                    TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED));
        }
        return Optional.of(policy);
    }

    private static void requireSameCoordinatorRelease(TrustedReleaseEvidence.VerifiedRole first,
            TrustedReleaseEvidence.VerifiedRole proof) {
        if (!first.acceptance().release().equals(proof.acceptance().release())
                || !Sha256Digests.equalSha256(first.observedArtifacts().coordinatorSha256(),
                        proof.observedArtifacts().coordinatorSha256())) {
            throw new IllegalArgumentException("Dataset roles require one independently observed Coordinator release");
        }
    }

    private static DatasetPhysicalServingPolicy.Qualification qualification(
            TrustedReleaseEvidence.VerifiedRole proof, TrustedReleaseRole expected) {
        var acceptance = proof.acceptance();
        if (acceptance.role() != expected) {
            throw new IllegalArgumentException("Wrong independent Dataset release role");
        }
        String suffix = ":S3:S3:INDEPENDENT_TARGET_V2";
        var independent = expected == TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED
                ? acceptance.cohorts().stream().filter(cohort -> cohort.endsWith(suffix))
                        .map(cohort -> ConnectorFormat.fromFormatName(
                                cohort.substring(0, cohort.length() - suffix.length())))
                        .collect(Collectors.toUnmodifiableSet())
                : Set.<ConnectorFormat>of();
        String ossDelimiter = ":S3:OSS:INDEPENDENT_TARGET_V2:";
        var ossTargets = new java.util.HashMap<ConnectorFormat, Set<String>>();
        if (expected == TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED) {
            acceptance.cohorts().stream().filter(cohort -> cohort.contains(ossDelimiter)).forEach(cohort -> {
                int delimiter = cohort.indexOf(ossDelimiter);
                var format = ConnectorFormat.fromFormatName(cohort.substring(0, delimiter));
                ossTargets.computeIfAbsent(format, ignored -> new TreeSet<>())
                        .add(cohort.substring(delimiter + ossDelimiter.length()));
            });
        }
        String ossSourcePrefix = "ICEBERG:OSS:S3:INDEPENDENT_TARGET_V2:";
        var ossSources = expected == TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED
                ? acceptance.cohorts().stream().filter(cohort -> cohort.startsWith(ossSourcePrefix))
                        .map(cohort -> cohort.substring(ossSourcePrefix.length()))
                        .collect(Collectors.toUnmodifiableSet())
                : Set.<String>of();
        return new DatasetPhysicalServingPolicy.Qualification(acceptance.artifacts().coordinatorSha256(),
                acceptance.acceptanceSha256(), acceptance.artifacts().inventorySha256(),
                acceptance.cohorts().stream().filter(cohort ->
                        expected != TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED
                        || (!cohort.endsWith(suffix) && !cohort.contains(ossDelimiter)
                                && !cohort.startsWith(ossSourcePrefix)))
                        .map(cohort -> TrustedReleaseEvidence.PHYSICAL_TYPED_SHUFFLE_COHORT.equals(cohort)
                                && expected == TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED
                                ? Set.of(ConnectorFormat.ICEBERG, ConnectorFormat.LANCE) : sourceCohort(cohort))
                        .collect(Collectors.toUnmodifiableSet()), independent, ossTargets, ossSources);
    }

    // A cohort is one exact sorted set of existing canonical format names, joined by colons.
    // A singleton means multiple inputs of the same format, not automatic qualification of other combinations.
    private static Set<ConnectorFormat> sourceCohort(String cohort) {
        var sourceNames = List.of(cohort.split(":", -1));
        if (sourceNames.size() != new TreeSet<>(sourceNames).size()
                || !cohort.equals(String.join(":", new TreeSet<>(sourceNames)))) {
            throw new IllegalArgumentException("Expected a canonical exact Dataset source cohort");
        }
        return sourceNames.stream().map(ConnectorFormat::fromFormatName)
                .collect(Collectors.toUnmodifiableSet());
    }
}
