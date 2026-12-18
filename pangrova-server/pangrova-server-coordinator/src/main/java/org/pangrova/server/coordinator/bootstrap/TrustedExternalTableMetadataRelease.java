package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.server.bootstrap.enums.ExternalMetadataReleaseCohort;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

/** Independent fixed-format storage roles from the existing trusted deployment owner. */
@Internal
public record TrustedExternalTableMetadataRelease(Optional<Enrollment> iceberg, Optional<Enrollment> paimon,
        Optional<Enrollment> icebergOss, Optional<Enrollment> paimonOss,
        Optional<TrustedReleaseEvidence.VerifiedRole> readPlanning) {
    public TrustedExternalTableMetadataRelease(Optional<Enrollment> iceberg, Optional<Enrollment> paimon,
            Optional<Enrollment> icebergOss, Optional<Enrollment> paimonOss) {
        this(iceberg, paimon, icebergOss, paimonOss, Optional.empty());
    }
    public TrustedExternalTableMetadataRelease(Optional<Enrollment> iceberg, Optional<Enrollment> paimon) {
        this(iceberg, paimon, Optional.empty(), Optional.empty());
    }
    public TrustedExternalTableMetadataRelease {
        Objects.requireNonNull(iceberg);
        Objects.requireNonNull(paimon);
        Objects.requireNonNull(icebergOss);
        Objects.requireNonNull(paimonOss);
        Objects.requireNonNull(readPlanning);
        readPlanning.ifPresent(proof -> {
            var registered = icebergOss.orElseThrow(() ->
                    new IllegalArgumentException("V161 planning requires its original OSS registration role"));
            if (registered.inventory().isEmpty()) {
                throw new IllegalArgumentException("V161 planning cannot use a metadata-only registration role");
            }
            requireSameCoordinator(registered.verified(), proof);
            new TrustedExternalIcebergReadPlanning(proof);
        });
        iceberg.ifPresent(value -> requireRole(ExternalMetadataReleaseCohort.ICEBERG_S3, value.verified()));
        paimon.ifPresent(value -> requireRole(ExternalMetadataReleaseCohort.PAIMON_S3, value.verified()));
        icebergOss.ifPresent(value -> requireRole(ExternalMetadataReleaseCohort.ICEBERG_OSS, value.verified()));
        paimonOss.ifPresent(value -> requireRole(ExternalMetadataReleaseCohort.PAIMON_OSS, value.verified()));
    }

    public static TrustedExternalTableMetadataRelease unavailable() {
        return new TrustedExternalTableMetadataRelease(Optional.empty(), Optional.empty());
    }

    private static final int MAX_BUDGET_FILE_BYTES = 32;

    /** Metadata roles default closed; only a signed Iceberg inventory profile carries an inventory. */
    static TrustedExternalTableMetadataRelease load(String[] args, Path coordinator)
            throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, "--external-metadata-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--external-metadata-release");
        var settings = VerifiedRoleDeployment.argument(args, "--external-metadata-observation-budget");
        var inventories = VerifiedRoleDeployment.argument(args, "--external-iceberg-inventory-directory");
        var planning = VerifiedRoleDeployment.argument(args, "--external-iceberg-planning-release");
        if (key.isEmpty() && manifest.isEmpty() && settings.isEmpty() && inventories.isEmpty()
                && planning.isEmpty()) return unavailable();
        if (key.isEmpty() || manifest.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("External metadata needs its trust key, release and observation budget");
        }
        var roles = VerifiedRoleDeployment.verifiedExternalTableMetadata(
                key.orElseThrow(), manifest.orElseThrow(), coordinator);
        long budget = readObservationBudget(settings.orElseThrow());
        boolean signedInventory = roles.values().stream().anyMatch(verified -> verified.externalMetadataArtifact()
                .orElseThrow().immutableInventorySha256().isPresent());
        if (signedInventory != inventories.isPresent()) {
            throw new IOException("External Iceberg read inventory requires its signed protected deployment directory");
        }
        return new TrustedExternalTableMetadataRelease(
                enrollment(roles, TrustedReleaseRole.ICEBERG_EXTERNAL_METADATA, budget, inventories),
                enrollment(roles, TrustedReleaseRole.PAIMON_EXTERNAL_METADATA, budget, inventories),
                enrollment(roles, TrustedReleaseRole.ICEBERG_OSS_EXTERNAL_METADATA, budget, inventories),
                enrollment(roles, TrustedReleaseRole.PAIMON_OSS_EXTERNAL_METADATA, budget, inventories),
                planning.isEmpty() ? Optional.empty() : Optional.of(
                        VerifiedRoleDeployment.verifiedExternalIcebergReadPlanning(
                                key.orElseThrow(), planning.orElseThrow(), coordinator)));
    }

    private static Optional<Enrollment> enrollment(Map<TrustedReleaseRole, TrustedReleaseEvidence.VerifiedRole> roles,
            TrustedReleaseRole role, long budget, Optional<Path> inventories) throws IOException {
        var verified = roles.get(role);
        if (verified == null) return Optional.empty();
        var document = inventories.isPresent() ? ExternalIcebergInventoryFiles.load(inventories.orElseThrow(), verified)
                : Optional.<ExternalIcebergInventoryFiles.Document>empty();
        return Optional.of(new Enrollment(verified, budget, document));
    }

    private static long readObservationBudget(Path file) throws IOException {
        if (!Files.isRegularFile(file)) throw new IOException("Missing external metadata observation budget");
        try (var input = Files.newInputStream(file)) {
            var bytes = input.readNBytes(MAX_BUDGET_FILE_BYTES + 1);
            if (bytes.length > MAX_BUDGET_FILE_BYTES) throw new IOException("Invalid external observation budget size");
            String text = new String(bytes, StandardCharsets.US_ASCII).strip();
            if (!text.matches("[1-9][0-9]*")) throw new IOException("Invalid external observation budget");
            return Long.parseLong(text);
        }
    }

    /** Explicit host observation budget supplied by the trusted role owner, not inferred from JVM heap. */
    public record Enrollment(TrustedReleaseEvidence.VerifiedRole verified, long totalObservationBytes,
            Optional<ExternalIcebergInventoryFiles.Document> inventory) {
        public Enrollment(TrustedReleaseEvidence.VerifiedRole verified, long totalObservationBytes) {
            this(verified, totalObservationBytes, Optional.empty());
        }

        public Enrollment {
            Objects.requireNonNull(verified);
            Objects.requireNonNull(inventory);
            if (!inventory.map(ExternalIcebergInventoryFiles.Document::sha256).equals(
                    verified.externalMetadataArtifact().orElseThrow().immutableInventorySha256())) {
                throw new IllegalArgumentException("External Iceberg proof differs from its deployed inventory");
            }
            if (totalObservationBytes < 2
                    || totalObservationBytes > 2 * ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES) {
                throw new IllegalArgumentException("External metadata requires an explicit positive observation limit");
            }
        }
    }

    Roles resolve(Stream<TrustedReleaseEvidence.VerifiedRole> otherRoles) {
        var selected = new EnumMap<ExternalMetadataReleaseCohort, Enrollment>(ExternalMetadataReleaseCohort.class);
        iceberg.ifPresent(value -> selected.put(ExternalMetadataReleaseCohort.ICEBERG_S3, value));
        paimon.ifPresent(value -> selected.put(ExternalMetadataReleaseCohort.PAIMON_S3, value));
        icebergOss.ifPresent(value -> selected.put(ExternalMetadataReleaseCohort.ICEBERG_OSS, value));
        paimonOss.ifPresent(value -> selected.put(ExternalMetadataReleaseCohort.PAIMON_OSS, value));
        if (selected.isEmpty()) return new Roles("", Map.of(), Optional.empty());
        var original = selected.values().iterator().next().verified();
        var qualifications = new HashMap<ExternalTableMetadataControl.Cohort,
                ExternalTableMetadataControl.Qualification>();
        selected.forEach((format, enrollment) -> {
            var verified = enrollment.verified();
            requireSameCoordinator(original, verified);
            var artifact = verified.externalMetadataArtifact().orElseThrow();
            var cohort = new ExternalTableMetadataControl.Cohort(
                    format.provider(), StorageType.valueOf(format.storage()));
            qualifications.put(cohort, new ExternalTableMetadataControl.Qualification(cohort,
                    verified.observedArtifacts().coordinatorSha256(), artifact.qualificationEvidenceSha256(),
                    artifact.serviceArtifactSha256(), artifact.loaderClosureSha256(),
                    enrollment.totalObservationBytes(), enrollment.inventory()));
        });
        otherRoles.forEach(proof -> requireSameCoordinator(original, proof));
        return new Roles(original.observedArtifacts().coordinatorSha256(), Map.copyOf(qualifications),
                readPlanning.map(TrustedExternalIcebergReadPlanning::new));
    }

    private static void requireSameCoordinator(TrustedReleaseEvidence.VerifiedRole original,
            TrustedReleaseEvidence.VerifiedRole other) {
        if (!original.acceptance().release().equals(other.acceptance().release())
                || !Sha256Digests.equalSha256(original.observedArtifacts().coordinatorSha256(),
                        other.observedArtifacts().coordinatorSha256())) {
            throw new IllegalArgumentException("External metadata requires its same observed Coordinator release");
        }
    }

    private static void requireRole(ExternalMetadataReleaseCohort cohort,
            TrustedReleaseEvidence.VerifiedRole verified) {
        if (verified.acceptance().role() != cohort.role()
                || !verified.acceptance().cohorts().equals(Set.of(cohort.name()))
                || !verified.externalMetadataArtifact().orElseThrow().cohort().equals(cohort.name())) {
            throw new IllegalArgumentException("Expected independently signed exact external metadata role");
        }
    }

    record Roles(String coordinatorArtifactSha256,
            Map<ExternalTableMetadataControl.Cohort, ExternalTableMetadataControl.Qualification> formats,
            Optional<TrustedExternalIcebergReadPlanning> readPlanning) {
        boolean present() { return !formats.isEmpty(); }

        void requireDeployment(CoordinatorBootstrapConfig config) {
            if (present() && (!config.role().isQuery() || !config.metadataEnabled() || !config.securityEnabled()
                    || config.securityConfig() == null || !config.securityConfig().authenticatesClients()
                    || config.core().pluginDirectory().isEmpty())) {
                throw new IllegalStateException(
                        "Qualified external metadata requires the existing authenticated durable query owner");
            }
        }

        void requireDurableOwner(boolean durableOwner) {
            if (present() && !durableOwner) {
                throw new IllegalStateException("Qualified external metadata requires its original durable owner");
            }
        }

        ExternalTableMetadataControl control(ExternalTableMetadataControl.Dependencies dependencies) {
            return new ExternalTableMetadataControl(coordinatorArtifactSha256, formats, dependencies, readPlanning);
        }
    }
}
