package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.coordinator.feature.DatasetPhysicalServingPolicy;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/** Explicitly supplied, separately verified Dataset roles for the existing trusted deployment owner. */
@Internal
public record TrustedDatasetRelease(
        Optional<TrustedReleaseEvidence.VerifiedRole> physicalVector,
        Optional<TrustedReleaseEvidence.VerifiedRole> terminalExport,
        Optional<TrustedReleaseEvidence.VerifiedRole> computeExport,
        Optional<TrustedReleaseEvidence.VerifiedRole> publicMaterialized) {
    public TrustedDatasetRelease {
        Objects.requireNonNull(physicalVector);
        Objects.requireNonNull(terminalExport);
        Objects.requireNonNull(computeExport);
        Objects.requireNonNull(publicMaterialized);
    }

    /** Ordinary startup carries no positive release evidence. */
    public static TrustedDatasetRelease unavailable() {
        return new TrustedDatasetRelease(Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    /** Uses the original independent role-specific factories; no role qualifies any other role. */
    Optional<DatasetPhysicalServingPolicy> policy(
            Optional<TrustedReleaseEvidence.VerifiedRole> synchronousAcceptance) {
        Objects.requireNonNull(synchronousAcceptance);
        var proofs = List.of(physicalVector, terminalExport, computeExport, publicMaterialized).stream()
                .flatMap(Optional::stream).toList();
        if (proofs.isEmpty()) return Optional.empty();
        var first = proofs.get(0);
        String artifact = first.observedArtifacts().coordinatorSha256();
        proofs.forEach(proof -> requireSameCoordinatorRelease(first, proof));
        synchronousAcceptance.ifPresent(proof -> requireSameCoordinatorRelease(first, proof));
        var policy = physicalVector.map(proof -> DatasetPhysicalServingPolicy.forQualifiedRelease(artifact,
                qualification(proof, TrustedReleaseRole.DATASET_PHYSICAL_VECTOR)))
                .orElseGet(DatasetPhysicalServingPolicy::unavailable);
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
        return new DatasetPhysicalServingPolicy.Qualification(acceptance.artifacts().coordinatorSha256(),
                acceptance.acceptanceSha256(), acceptance.artifacts().inventorySha256(),
                acceptance.cohorts().stream().map(TrustedDatasetRelease::sourceCohort)
                        .collect(Collectors.toUnmodifiableSet()));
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
