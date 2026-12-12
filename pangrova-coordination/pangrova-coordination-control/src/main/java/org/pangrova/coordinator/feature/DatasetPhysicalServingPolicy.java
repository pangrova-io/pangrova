package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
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

        @Override
        public Set<Set<ConnectorFormat>> sourceCohorts() {
            return Set.copyOf(sourceCohorts);
        }
    }

    private final Optional<Qualification> release;
    private final Optional<Qualification> terminalExportRelease;
    private final Optional<Qualification> computeExportRelease;
    private final Optional<Qualification> publicMaterializedRelease;

    private DatasetPhysicalServingPolicy(Optional<Qualification> release,
            Optional<Qualification> terminalExportRelease, Optional<Qualification> computeExportRelease,
            Optional<Qualification> publicMaterializedRelease) {
        this.release = release;
        this.terminalExportRelease = terminalExportRelease;
        this.computeExportRelease = computeExportRelease;
        this.publicMaterializedRelease = publicMaterializedRelease;
    }

    /** No public physical capability until independent release acceptance exists. */
    public static DatasetPhysicalServingPolicy unavailable() {
        return new DatasetPhysicalServingPolicy(Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    /** Consumed by a release owner only, with the independently observed current artifact identity. */
    public static DatasetPhysicalServingPolicy forQualifiedRelease(String runningCoordinatorArtifactSha256,
            Qualification proof) {
        Objects.requireNonNull(proof);
        if (!Sha256Digests.equalSha256(runningCoordinatorArtifactSha256, proof.coordinatorArtifactSha256())) {
            throw new IllegalArgumentException("Physical qualification belongs to another Coordinator artifact");
        }
        return new DatasetPhysicalServingPolicy(
                Optional.of(proof), Optional.empty(), Optional.empty(), Optional.empty());
    }

    /** A separate positive same-release terminal export observation; it never enables public physical reads. */
    public DatasetPhysicalServingPolicy withQualifiedTerminalExport(String runningCoordinatorArtifactSha256,
            Qualification proof) {
        Objects.requireNonNull(proof);
        if (!Sha256Digests.equalSha256(runningCoordinatorArtifactSha256, proof.coordinatorArtifactSha256())
                || differentArtifact(release, runningCoordinatorArtifactSha256)
                || differentArtifact(computeExportRelease, runningCoordinatorArtifactSha256)
                || differentArtifact(publicMaterializedRelease, runningCoordinatorArtifactSha256)) {
            throw new IllegalArgumentException("Terminal export qualification belongs to another Coordinator artifact");
        }
        return new DatasetPhysicalServingPolicy(
                release, Optional.of(proof), computeExportRelease, publicMaterializedRelease);
    }

    /** Independent same-release retained compute evidence, not inferred from terminal output acceptance. */
    public DatasetPhysicalServingPolicy withQualifiedComputeExport(String runningCoordinatorArtifactSha256,
            Qualification proof) {
        Objects.requireNonNull(proof);
        if (!Sha256Digests.equalSha256(runningCoordinatorArtifactSha256, proof.coordinatorArtifactSha256())
                || differentArtifact(release, runningCoordinatorArtifactSha256)
                || differentArtifact(terminalExportRelease, runningCoordinatorArtifactSha256)
                || differentArtifact(publicMaterializedRelease, runningCoordinatorArtifactSha256)) {
            throw new IllegalArgumentException("Compute export qualification belongs to another Coordinator artifact");
        }
        return new DatasetPhysicalServingPolicy(
                release, terminalExportRelease, Optional.of(proof), publicMaterializedRelease);
    }

    /** Separate full-chain release evidence for the ordinary materialized Dataset serving route. */
    public DatasetPhysicalServingPolicy withQualifiedPublicMaterialized(String runningCoordinatorArtifactSha256,
            Qualification proof) {
        Objects.requireNonNull(proof);
        if (!Sha256Digests.equalSha256(runningCoordinatorArtifactSha256, proof.coordinatorArtifactSha256())
                || differentArtifact(release, runningCoordinatorArtifactSha256)
                || differentArtifact(terminalExportRelease, runningCoordinatorArtifactSha256)
                || differentArtifact(computeExportRelease, runningCoordinatorArtifactSha256)) {
            throw new IllegalArgumentException("Materialized Dataset qualification belongs to another release");
        }
        return new DatasetPhysicalServingPolicy(release, terminalExportRelease, computeExportRelease,
                Optional.of(proof));
    }

    private static boolean differentArtifact(Optional<Qualification> original, String artifact) {
        return original.filter(proof -> !Sha256Digests.equalSha256(proof.coordinatorArtifactSha256(), artifact))
                .isPresent();
    }

    Optional<String> terminalExportInventory(List<TrainingDatasetStatementService.SourceVersion> sources) {
        return exportInventory(sources, terminalExportRelease);
    }

    Optional<String> computeExportInventory(List<TrainingDatasetStatementService.SourceVersion> sources) {
        return exportInventory(sources, computeExportRelease);
    }

    private static Optional<String> exportInventory(List<TrainingDatasetStatementService.SourceVersion> sources,
            Optional<Qualification> qualified) {
        if (sources.size() < 2 || qualified.isEmpty()) return Optional.empty();
        try {
            var formats = sources.stream().map(source -> ConnectorFormat.fromFormatName(source.format()))
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
            return qualified.filter(proof -> proof.sourceCohorts().contains(formats))
                    .map(Qualification::nativeInventorySha256);
        } catch (IllegalArgumentException unsupported) {
            return Optional.empty();
        }
    }

    boolean terminalExportEnabled() { return terminalExportRelease.isPresent(); }

    boolean computeExportEnabled() { return computeExportRelease.isPresent(); }

    boolean publicMaterializedEnabled() {
        return publicMaterializedRelease.isPresent() && terminalExportEnabled() && computeExportEnabled();
    }

    Optional<String> publicMaterializedInventory(List<TrainingDatasetStatementService.SourceVersion> sources) {
        if (terminalExportInventory(sources).isEmpty() || computeExportInventory(sources).isEmpty()) {
            return Optional.empty();
        }
        return exportInventory(sources, publicMaterializedRelease);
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

    /** Existing physical-vector evidence is S3-only; a format match is not OSS qualification. */
    boolean approvesRetained(List<Source> sources) {
        return sources.stream().allMatch(source -> source.location().startsWith("s3://"))
                && approves(sources.stream().map(source -> new TrainingDatasetStatementService.SourceVersion(
                        source.id(), source.format(), source.snapshot())).toList());
    }

    /** Requires the exact same inventory and real Native operators at dispatch time. */
    boolean supports(CapabilityInventory inventory) {
        return release.filter(proof -> Sha256Digests.matchesSha256(
                inventory.toByteArray(), proof.nativeInventorySha256())).isPresent()
                && PhysicalLocatorPagePlan.supportsPage(inventory);
    }

    boolean enabled() { return release.isPresent(); }
}
