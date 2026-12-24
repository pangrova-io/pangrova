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
 * The bootstrap requires independent evidence for each same-release Native cohort.
 */
@Internal
public final class DatasetPhysicalServingPolicy {
    private static final Set<ConnectorFormat> TYPED_SHUFFLE_FORMATS = Set.of(
            ConnectorFormat.ICEBERG, ConnectorFormat.LANCE);

    /** Original release evidence and exact immutable Native inventory accepted by that release. */
    public record Qualification(String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
            String nativeInventorySha256, Set<Set<ConnectorFormat>> sourceCohorts,
            Set<ConnectorFormat> independentS3Targets,
            java.util.Map<ConnectorFormat, Set<String>> independentOssTargets, Set<String> icebergOssSources) {
        public Qualification(String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
                String nativeInventorySha256, Set<Set<ConnectorFormat>> sourceCohorts,
                Set<ConnectorFormat> independentS3Targets,
                java.util.Map<ConnectorFormat, Set<String>> independentOssTargets) {
            this(coordinatorArtifactSha256, acceptanceEvidenceSha256, nativeInventorySha256, sourceCohorts,
                    independentS3Targets, independentOssTargets, Set.of());
        }
        public Qualification(String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
                String nativeInventorySha256, Set<Set<ConnectorFormat>> sourceCohorts,
                Set<ConnectorFormat> independentS3Targets) {
            this(coordinatorArtifactSha256, acceptanceEvidenceSha256, nativeInventorySha256, sourceCohorts,
                    independentS3Targets, java.util.Map.of());
        }
        public Qualification(String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
                String nativeInventorySha256, Set<Set<ConnectorFormat>> sourceCohorts) {
            this(coordinatorArtifactSha256, acceptanceEvidenceSha256, nativeInventorySha256, sourceCohorts, Set.of());
        }
        public Qualification {
            for (String digest : List.of(coordinatorArtifactSha256, acceptanceEvidenceSha256,
                    nativeInventorySha256)) {
                if (!Sha256Digests.isSha256Hex(digest)) {
                    throw new IllegalArgumentException("Qualified physical release requires exact evidence digests");
                }
            }
            sourceCohorts = sourceCohorts.stream().map(Set::copyOf)
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
            independentS3Targets = Set.copyOf(independentS3Targets);
            independentOssTargets = independentOssTargets.entrySet().stream().collect(
                    java.util.stream.Collectors.toUnmodifiableMap(java.util.Map.Entry::getKey,
                            entry -> Set.copyOf(entry.getValue())));
            if (independentOssTargets.values().stream().anyMatch(workers -> workers.isEmpty()
                    || workers.stream().anyMatch(worker -> !worker.matches("[A-Za-z0-9._-]{1,128}")))) {
                throw new IllegalArgumentException("Typed OSS target requires an exact independently enrolled Worker");
            }
            icebergOssSources = Set.copyOf(icebergOssSources);
            if (icebergOssSources.stream().anyMatch(worker -> !worker.matches("[A-Za-z0-9._-]{1,128}"))) {
                throw new IllegalArgumentException("Invalid signed Iceberg OSS source Worker cohort");
            }
            if ((sourceCohorts.isEmpty() && independentS3Targets.isEmpty() && independentOssTargets.isEmpty()
                    && icebergOssSources.isEmpty())
                    || sourceCohorts.stream().anyMatch(Set::isEmpty)) {
                throw new IllegalArgumentException("Qualified physical release requires explicit source cohorts");
            }
        }

        @Override
        public Set<ConnectorFormat> independentS3Targets() {
            return Set.copyOf(independentS3Targets);
        }

        @Override
        public Set<String> icebergOssSources() { return Set.copyOf(icebergOssSources); }

        @Override
        public java.util.Map<ConnectorFormat, Set<String>> independentOssTargets() {
            return java.util.Map.copyOf(independentOssTargets);
        }

        @Override
        public Set<Set<ConnectorFormat>> sourceCohorts() {
            return Set.copyOf(sourceCohorts);
        }
    }

    private final Optional<Qualification> release;
    private final Optional<Qualification> singletonRelease;
    private final Optional<Qualification> singletonTerminalExportRelease;
    private final Optional<Qualification> terminalExportRelease;
    private final Optional<Qualification> computeExportRelease;
    private final Optional<Qualification> publicMaterializedRelease;
    private final Optional<Qualification> publicS3BlobReadRelease;
    private final Optional<Qualification> typedMaterializedRelease;
    private final Optional<ObservedTypedCandidate> observedTypedCandidate;

    /** Process-only preflight observation; deliberately not a trusted public release. */
    private record ObservedTypedCandidate(String coordinator, String inventory, Set<ConnectorFormat> formats) {
        private ObservedTypedCandidate {
            if (!Sha256Digests.isSha256Hex(coordinator) || !Sha256Digests.isSha256Hex(inventory)
                    || formats.isEmpty()) {
                throw new IllegalArgumentException("Typed candidate requires observed exact deployment identity");
            }
            formats = Set.copyOf(formats);
        }
    }

    private DatasetPhysicalServingPolicy(Optional<Qualification> release, Optional<Qualification> singletonRelease,
            Optional<Qualification> terminalExportRelease, Optional<Qualification> computeExportRelease,
            Optional<Qualification> publicMaterializedRelease, Optional<Qualification> singletonTerminalExportRelease,
            Optional<Qualification> publicS3BlobReadRelease, Optional<Qualification> typedMaterializedRelease,
            Optional<ObservedTypedCandidate> observedTypedCandidate) {
        if (List.of(release, singletonRelease, terminalExportRelease, computeExportRelease,
                publicMaterializedRelease, singletonTerminalExportRelease, publicS3BlobReadRelease).stream()
                .anyMatch(role -> role.filter(proof -> !proof.independentS3Targets().isEmpty()
                        || !proof.independentOssTargets().isEmpty()
                        || !proof.icebergOssSources().isEmpty()).isPresent())) {
            throw new IllegalArgumentException("Independent typed storage evidence cannot authorize another role");
        }
        this.observedTypedCandidate = observedTypedCandidate;
        if (observedTypedCandidate.isPresent() && (typedMaterializedRelease.isPresent()
                || release.isPresent() || singletonRelease.isPresent() || publicMaterializedRelease.isPresent()
                || publicS3BlobReadRelease.isPresent())) {
            throw new IllegalArgumentException("Private typed observation cannot activate public release");
        }
        this.typedMaterializedRelease = typedMaterializedRelease;
        typedMaterializedRelease.ifPresent(typed -> {
            if (typed.sourceCohorts().stream().anyMatch(cohort -> cohort.size() != 1
                    && !cohort.equals(TYPED_SHUFFLE_FORMATS))
                    || List.of(release, singletonRelease, terminalExportRelease, computeExportRelease,
                            publicMaterializedRelease, singletonTerminalExportRelease, publicS3BlobReadRelease).stream()
                            .anyMatch(other -> differentArtifact(other, typed.coordinatorArtifactSha256())
                                    || other.filter(proof -> Sha256Digests.equalSha256(proof.acceptanceEvidenceSha256(),
                                            typed.acceptanceEvidenceSha256())).isPresent())) {
                throw new IllegalArgumentException("Typed materialized Dataset requires its independent release");
            }
        });
        this.publicS3BlobReadRelease = publicS3BlobReadRelease;
        this.singletonTerminalExportRelease = singletonTerminalExportRelease;
        singletonTerminalExportRelease.ifPresent(single -> {
            if (single.sourceCohorts().stream().anyMatch(cohort -> cohort.size() != 1)
                    || List.of(release, singletonRelease, terminalExportRelease, computeExportRelease,
                            publicMaterializedRelease).stream()
                            .anyMatch(other -> differentArtifact(other, single.coordinatorArtifactSha256()))) {
                throw new IllegalArgumentException("Singleton export requires separate same-release evidence");
            }
        });
        this.release = release;
        this.singletonRelease = singletonRelease;
        this.terminalExportRelease = terminalExportRelease;
        this.computeExportRelease = computeExportRelease;
        this.publicMaterializedRelease = publicMaterializedRelease;
    }

    /** No public physical capability until independent release acceptance exists. */
    public static DatasetPhysicalServingPolicy unavailable() {
        return new DatasetPhysicalServingPolicy(
                Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.empty());
    }

    /** Consumed by a release owner only, with the independently observed current artifact identity. */
    public static DatasetPhysicalServingPolicy forQualifiedRelease(String runningCoordinatorArtifactSha256,
            Qualification proof) {
        Objects.requireNonNull(proof);
        if (!Sha256Digests.equalSha256(runningCoordinatorArtifactSha256, proof.coordinatorArtifactSha256())) {
            throw new IllegalArgumentException("Physical qualification belongs to another Coordinator artifact");
        }
        return new DatasetPhysicalServingPolicy(
                Optional.of(proof), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.empty());
    }

    /** A separate positive same-release terminal export observation; it never enables public physical reads. */
    public DatasetPhysicalServingPolicy withQualifiedTerminalExport(String runningCoordinatorArtifactSha256,
            Qualification proof) {
        Objects.requireNonNull(proof);
        if (!Sha256Digests.equalSha256(runningCoordinatorArtifactSha256, proof.coordinatorArtifactSha256())
                || differentArtifact(release, runningCoordinatorArtifactSha256)
                || differentArtifact(singletonRelease, runningCoordinatorArtifactSha256)
                || differentArtifact(computeExportRelease, runningCoordinatorArtifactSha256)
                || differentArtifact(publicMaterializedRelease, runningCoordinatorArtifactSha256)) {
            throw new IllegalArgumentException("Terminal export qualification belongs to another Coordinator artifact");
        }
        return new DatasetPhysicalServingPolicy(
                release, singletonRelease, Optional.of(proof), computeExportRelease,
                publicMaterializedRelease, singletonTerminalExportRelease,
                publicS3BlobReadRelease, typedMaterializedRelease,
                observedTypedCandidate);
    }

    /** Independent same-release retained compute evidence, not inferred from terminal output acceptance. */
    public DatasetPhysicalServingPolicy withQualifiedComputeExport(String runningCoordinatorArtifactSha256,
            Qualification proof) {
        Objects.requireNonNull(proof);
        if (!Sha256Digests.equalSha256(runningCoordinatorArtifactSha256, proof.coordinatorArtifactSha256())
                || differentArtifact(release, runningCoordinatorArtifactSha256)
                || differentArtifact(singletonRelease, runningCoordinatorArtifactSha256)
                || differentArtifact(terminalExportRelease, runningCoordinatorArtifactSha256)
                || differentArtifact(publicMaterializedRelease, runningCoordinatorArtifactSha256)) {
            throw new IllegalArgumentException("Compute export qualification belongs to another Coordinator artifact");
        }
        return new DatasetPhysicalServingPolicy(
                release, singletonRelease, terminalExportRelease, Optional.of(proof),
                publicMaterializedRelease, singletonTerminalExportRelease,
                publicS3BlobReadRelease, typedMaterializedRelease,
                observedTypedCandidate);
    }

    /** Separate full-chain release evidence for the ordinary materialized Dataset serving route. */
    public DatasetPhysicalServingPolicy withQualifiedPublicMaterialized(String runningCoordinatorArtifactSha256,
            Qualification proof) {
        Objects.requireNonNull(proof);
        if (!Sha256Digests.equalSha256(runningCoordinatorArtifactSha256, proof.coordinatorArtifactSha256())
                || differentArtifact(release, runningCoordinatorArtifactSha256)
                || differentArtifact(singletonRelease, runningCoordinatorArtifactSha256)
                || differentArtifact(terminalExportRelease, runningCoordinatorArtifactSha256)
                || differentArtifact(computeExportRelease, runningCoordinatorArtifactSha256)) {
            throw new IllegalArgumentException("Materialized Dataset qualification belongs to another release");
        }
        return new DatasetPhysicalServingPolicy(release, singletonRelease, terminalExportRelease, computeExportRelease,
                Optional.of(proof), singletonTerminalExportRelease, publicS3BlobReadRelease, typedMaterializedRelease,
                observedTypedCandidate);
    }

    /** Separate S3 singleton qualification; a same-format vector grant cannot stand in for it. */
    public DatasetPhysicalServingPolicy withQualifiedSingleton(String runningCoordinatorArtifactSha256,
            Qualification proof) {
        Objects.requireNonNull(proof);
        if (!Sha256Digests.equalSha256(runningCoordinatorArtifactSha256, proof.coordinatorArtifactSha256())
                || differentArtifact(release, runningCoordinatorArtifactSha256)
                || singletonRelease.isPresent()
                || differentArtifact(terminalExportRelease, runningCoordinatorArtifactSha256)
                || differentArtifact(computeExportRelease, runningCoordinatorArtifactSha256)
                || differentArtifact(publicMaterializedRelease, runningCoordinatorArtifactSha256)
                || proof.sourceCohorts().stream().anyMatch(cohort -> cohort.size() != 1)) {
            throw new IllegalArgumentException(
                    "Singleton Dataset qualification requires separate same-release evidence");
        }
        return new DatasetPhysicalServingPolicy(release, Optional.of(proof), terminalExportRelease,
                computeExportRelease, publicMaterializedRelease, singletonTerminalExportRelease,
                publicS3BlobReadRelease, typedMaterializedRelease,
                observedTypedCandidate);
    }

    /** Only one exact retained source at the terminal sink. No shuffle or physical serving authority. */
    public DatasetPhysicalServingPolicy withQualifiedSingletonTerminalExport(String runningCoordinatorArtifactSha256,
            Qualification proof) {
        if (singletonTerminalExportRelease.isPresent()
                || !Sha256Digests.equalSha256(runningCoordinatorArtifactSha256, proof.coordinatorArtifactSha256())) {
            throw new IllegalArgumentException("Singleton terminal export requires its original release");
        }
        return new DatasetPhysicalServingPolicy(release, singletonRelease, terminalExportRelease, computeExportRelease,
                publicMaterializedRelease, Optional.of(proof), publicS3BlobReadRelease, typedMaterializedRelease,
                observedTypedCandidate);
    }

    /** A public media window requires its own same-release evidence in addition to the retained page grant. */
    public DatasetPhysicalServingPolicy withQualifiedPublicS3BlobRead(String runningCoordinatorArtifactSha256,
            Qualification proof) {
        var singleton = singletonRelease.orElseThrow(() ->
                new IllegalArgumentException("Public S3 Blob requires an independent singleton Dataset grant"));
        var lance = Set.of(ConnectorFormat.LANCE);
        if (!proof.sourceCohorts().equals(Set.of(lance)) || !singleton.sourceCohorts().contains(lance)
                || publicS3BlobReadRelease.isPresent()
                || !Sha256Digests.equalSha256(runningCoordinatorArtifactSha256, proof.coordinatorArtifactSha256())
                || !Sha256Digests.equalSha256(singleton.coordinatorArtifactSha256(), proof.coordinatorArtifactSha256())
                || !Sha256Digests.equalSha256(singleton.nativeInventorySha256(), proof.nativeInventorySha256())
                || Sha256Digests.equalSha256(singleton.acceptanceEvidenceSha256(), proof.acceptanceEvidenceSha256())) {
            throw new IllegalArgumentException("Public S3 Blob requires its own Lance acceptance and exact inventory");
        }
        return new DatasetPhysicalServingPolicy(release, singletonRelease, terminalExportRelease, computeExportRelease,
                publicMaterializedRelease, singletonTerminalExportRelease,
                Optional.of(proof), typedMaterializedRelease, observedTypedCandidate);
    }

    /** Only independent full-chain typed export/read acceptance may open an exact VECTOR cohort. */
    public DatasetPhysicalServingPolicy withQualifiedTypedMaterialized(String runningArtifact, Qualification proof) {
        if (typedMaterializedRelease.isPresent()
                || !Sha256Digests.equalSha256(runningArtifact, proof.coordinatorArtifactSha256())) {
            throw new IllegalArgumentException("Typed materialized Dataset requires independent same-release evidence");
        }
        return new DatasetPhysicalServingPolicy(release, singletonRelease, terminalExportRelease, computeExportRelease,
                publicMaterializedRelease, singletonTerminalExportRelease, publicS3BlobReadRelease, Optional.of(proof),
                observedTypedCandidate);
    }

    /** Only a disposable private qualification process installs an observed runtime inventory. */
    public DatasetPhysicalServingPolicy withObservedTypedCandidate(String coordinator, String inventory,
            Set<ConnectorFormat> formats) {
        if (observedTypedCandidate.isPresent() || typedMaterializedRelease.isPresent()
                || release.isPresent() || singletonRelease.isPresent() || publicMaterializedRelease.isPresent()
                || publicS3BlobReadRelease.isPresent()) {
            throw new IllegalArgumentException("Private typed observation is not public qualification");
        }
        return new DatasetPhysicalServingPolicy(release, singletonRelease, terminalExportRelease, computeExportRelease,
                publicMaterializedRelease, singletonTerminalExportRelease, publicS3BlobReadRelease,
                typedMaterializedRelease, Optional.of(new ObservedTypedCandidate(coordinator, inventory, formats)));
    }

    Optional<String> observedTypedInventory() {
        return observedTypedCandidate.map(ObservedTypedCandidate::inventory);
    }

    boolean matchesObservedTypedCandidate(String inventory, String format) {
        return observedTypedCandidate.filter(observed -> Sha256Digests.equalSha256(observed.inventory(), inventory)
                && observed.formats().contains(ConnectorFormat.fromFormatName(format))).isPresent();
    }

    boolean typedMaterializedEnabled() { return typedMaterializedRelease.isPresent(); }

    Optional<String> typedMaterializedInventory(List<TrainingDatasetStatementService.SourceVersion> sources) {
        if (sources.size() == 1) return exportInventory(sources, typedMaterializedRelease);
        if (!typedShuffleEnabled() || sources.size() != 2 || sources.stream().map(
                TrainingDatasetStatementService.SourceVersion::sourceId).distinct().count() != 2) {
            return Optional.empty();
        }
        try {
            var formats = sources.stream().map(source -> ConnectorFormat.fromFormatName(source.format()))
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
            if (!formats.equals(TYPED_SHUFFLE_FORMATS)) return Optional.empty();
        } catch (IllegalArgumentException unsupported) {
            return Optional.empty();
        }
        return exportInventory(sources, typedMaterializedRelease).filter(inventory ->
                publicMaterializedInventory(sources).filter(inventory::equals).isPresent()
                && terminalExportInventory(sources).filter(inventory::equals).isPresent()
                && computeExportInventory(sources).filter(inventory::equals).isPresent());
    }

    boolean typedShuffleEnabled() {
        return publicMaterializedEnabled() && typedMaterializedRelease.filter(qualification ->
                qualification.sourceCohorts().contains(TYPED_SHUFFLE_FORMATS)).isPresent();
    }

    Optional<String> typedIndependentS3Inventory(List<TrainingDatasetStatementService.SourceVersion> sources) {
        if (sources.size() != 1) return Optional.empty();
        try {
            var format = ConnectorFormat.fromFormatName(sources.get(0).format());
            return typedMaterializedRelease.filter(proof -> proof.independentS3Targets().contains(format))
                    .map(Qualification::nativeInventorySha256);
        } catch (IllegalArgumentException unsupported) {
            return Optional.empty();
        }
    }

    Optional<String> typedIndependentOssInventory(List<TrainingDatasetStatementService.SourceVersion> sources) {
        return typedIndependentOssWorkers(sources).isEmpty() ? Optional.empty()
                : typedMaterializedRelease.map(Qualification::nativeInventorySha256);
    }

    Set<String> typedIndependentOssWorkers(List<TrainingDatasetStatementService.SourceVersion> sources) {
        if (sources.size() != 1) return Set.of();
        try {
            var format = ConnectorFormat.fromFormatName(sources.get(0).format());
            return typedMaterializedRelease.map(proof -> proof.independentOssTargets().getOrDefault(format, Set.of()))
                    .orElseGet(Set::of);
        } catch (IllegalArgumentException unsupported) {
            return Set.of();
        }
    }

    boolean typedIcebergOssSourceEnabled() {
        return typedMaterializedRelease.filter(proof -> !proof.icebergOssSources().isEmpty()).isPresent();
    }

    Set<String> typedIcebergOssWorkers(List<TrainingDatasetStatementService.SourceVersion> sources) {
        if (sources.size() != 1 || !ConnectorFormat.ICEBERG.formatName().equals(sources.get(0).format())) {
            return Set.of();
        }
        return typedMaterializedRelease.map(Qualification::icebergOssSources).orElseGet(Set::of);
    }

    Optional<String> typedIcebergOssInventory(List<TrainingDatasetStatementService.SourceVersion> sources) {
        return typedIcebergOssWorkers(sources).isEmpty() ? Optional.empty()
                : typedMaterializedRelease.map(Qualification::nativeInventorySha256);
    }

    boolean publicS3BlobReadEnabled() { return publicS3BlobReadRelease.isPresent(); }

    boolean supportsPublicS3BlobRead(CapabilityInventory inventory) {
        return matches(inventory, publicS3BlobReadRelease) && supportsSingleton(inventory);
    }

    boolean approvesSingleton(List<TrainingDatasetStatementService.SourceVersion> sources) {
        if (sources.size() != 1 || singletonRelease.isEmpty()) return false;
        try {
            return singletonRelease.orElseThrow().sourceCohorts()
                    .contains(Set.of(ConnectorFormat.fromFormatName(sources.get(0).format())));
        } catch (IllegalArgumentException unsupported) {
            return false;
        }
    }

    boolean approvesRetainedSingleton(List<Source> sources) {
        return sources.size() == 1 && sources.get(0).location().startsWith("s3://")
                && approvesSingleton(List.of(new TrainingDatasetStatementService.SourceVersion(
                        sources.get(0).id(), sources.get(0).format(), sources.get(0).snapshot())));
    }

    boolean supportsSingleton(CapabilityInventory inventory) {
        return matches(inventory, singletonRelease);
    }

    private static boolean differentArtifact(Optional<Qualification> original, String artifact) {
        return original.filter(proof -> !Sha256Digests.equalSha256(proof.coordinatorArtifactSha256(), artifact))
                .isPresent();
    }

    Optional<String> terminalExportInventory(List<TrainingDatasetStatementService.SourceVersion> sources) {
        return exportInventory(sources, sources.size() == 1 ? singletonTerminalExportRelease : terminalExportRelease);
    }

    Optional<String> computeExportInventory(List<TrainingDatasetStatementService.SourceVersion> sources) {
        return sources.size() < 2 ? Optional.empty() : exportInventory(sources, computeExportRelease);
    }

    private static Optional<String> exportInventory(List<TrainingDatasetStatementService.SourceVersion> sources,
            Optional<Qualification> qualified) {
        if (sources.isEmpty() || qualified.isEmpty()) return Optional.empty();
        try {
            var formats = sources.stream().map(source -> ConnectorFormat.fromFormatName(source.format()))
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
            return qualified.filter(proof -> proof.sourceCohorts().contains(formats))
                    .map(Qualification::nativeInventorySha256);
        } catch (IllegalArgumentException unsupported) {
            return Optional.empty();
        }
    }

    boolean terminalExportEnabled() {
        return terminalExportRelease.isPresent() || singletonTerminalExportRelease.isPresent();
    }

    boolean computeExportEnabled() { return computeExportRelease.isPresent(); }

    boolean publicMaterializedEnabled() {
        return publicMaterializedRelease.isPresent() && terminalExportRelease.isPresent() && computeExportEnabled();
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
        return matches(inventory, release);
    }

    private static boolean matches(CapabilityInventory inventory, Optional<Qualification> proof) {
        return inventory != null && proof.filter(accepted -> Sha256Digests.matchesSha256(
                inventory.toByteArray(), accepted.nativeInventorySha256())).isPresent()
                && PhysicalLocatorPagePlan.supportsPage(inventory);
    }

    boolean enabled() { return release.isPresent(); }

    boolean publicPhysicalEnabled() { return release.isPresent() || singletonRelease.isPresent(); }

}
