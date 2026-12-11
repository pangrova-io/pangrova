package org.pangrova.coordinator.feature;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.protocol.v2.CapabilityInventory;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Release-owned explicit approval, never inferred from a caller request or the private qualification flag.
 * The current bootstrap supplies unavailable until a real same-release Native cohort is qualified.
 */
@Internal
public final class DatasetPhysicalServingPolicy {
    /** Original release evidence and exact immutable Native inventory accepted by that release. */
    public record Qualification(String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
            String nativeInventorySha256, Set<Set<ConnectorFormat>> sourceCohorts) {
        public Qualification {
            for (String digest : List.of(coordinatorArtifactSha256, acceptanceEvidenceSha256,
                    nativeInventorySha256)) {
                if (!Sha256Digests.isSha256Hex(digest)) {
                    throw new IllegalArgumentException("Qualified physical release requires exact evidence digests");
                }
            }
            sourceCohorts = sourceCohorts.stream().map(Set::copyOf)
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
            if (sourceCohorts.isEmpty() || sourceCohorts.stream().anyMatch(Set::isEmpty)) {
                throw new IllegalArgumentException("Qualified physical release requires explicit source cohorts");
            }
        }
    }

    private final Optional<Qualification> release;

    private DatasetPhysicalServingPolicy(Optional<Qualification> release) {
        this.release = release;
    }

    /** No public physical capability until independent release acceptance exists. */
    public static DatasetPhysicalServingPolicy unavailable() {
        return new DatasetPhysicalServingPolicy(Optional.empty());
    }

    /** Consumed by a release owner only, with the independently observed current artifact identity. */
    public static DatasetPhysicalServingPolicy forQualifiedRelease(String runningCoordinatorArtifactSha256,
            Qualification proof) {
        Objects.requireNonNull(proof);
        if (!Sha256Digests.equalSha256(runningCoordinatorArtifactSha256, proof.coordinatorArtifactSha256())) {
            throw new IllegalArgumentException("Physical qualification belongs to another Coordinator artifact");
        }
        return new DatasetPhysicalServingPolicy(Optional.of(proof));
    }

    /** Checks only the previously approved strict vector cohort, not individual read authority. */
    boolean approves(List<TrainingDatasetStatementService.SourceVersion> sources) {
        if (sources.size() < 2 || release.isEmpty()) return false;
        try {
            var formats = sources.stream().map(source -> ConnectorFormat.fromFormatName(source.format()))
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
            return release.orElseThrow().sourceCohorts().contains(formats);
        } catch (IllegalArgumentException unsupported) {
            return false;
        }
    }

    /** Requires the exact same inventory and real Native operators at dispatch time. */
    boolean supports(CapabilityInventory inventory) {
        return release.filter(proof -> Sha256Digests.matchesSha256(
                inventory.toByteArray(), proof.nativeInventorySha256())).isPresent()
                && PhysicalLocatorPagePlan.supportsPage(inventory);
    }

    boolean enabled() { return release.isPresent(); }
}
