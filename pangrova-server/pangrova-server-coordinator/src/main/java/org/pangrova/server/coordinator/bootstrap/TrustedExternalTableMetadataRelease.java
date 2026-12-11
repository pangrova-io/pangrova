package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;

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
        Optional<Enrollment> icebergOss, Optional<Enrollment> paimonOss) {
    public TrustedExternalTableMetadataRelease(Optional<Enrollment> iceberg, Optional<Enrollment> paimon) {
        this(iceberg, paimon, Optional.empty(), Optional.empty());
    }
    public TrustedExternalTableMetadataRelease {
        Objects.requireNonNull(iceberg);
        Objects.requireNonNull(paimon);
        Objects.requireNonNull(icebergOss);
        Objects.requireNonNull(paimonOss);
        iceberg.ifPresent(value -> Format.ICEBERG_S3.requireRole(value.verified()));
        paimon.ifPresent(value -> Format.PAIMON_S3.requireRole(value.verified()));
        icebergOss.ifPresent(value -> Format.ICEBERG_OSS.requireRole(value.verified()));
        paimonOss.ifPresent(value -> Format.PAIMON_OSS.requireRole(value.verified()));
    }

    public static TrustedExternalTableMetadataRelease unavailable() {
        return new TrustedExternalTableMetadataRelease(Optional.empty(), Optional.empty());
    }

    /** Explicit host observation budget supplied by the trusted role owner, not inferred from JVM heap. */
    public record Enrollment(TrustedReleaseEvidence.VerifiedRole verified, long totalObservationBytes) {
        public Enrollment {
            Objects.requireNonNull(verified);
            if (totalObservationBytes < 2
                    || totalObservationBytes > 2 * ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES) {
                throw new IllegalArgumentException("External metadata requires an explicit positive observation limit");
            }
        }
    }

    Roles resolve(Stream<TrustedReleaseEvidence.VerifiedRole> otherRoles) {
        var selected = new EnumMap<Format, Enrollment>(Format.class);
        iceberg.ifPresent(value -> selected.put(Format.ICEBERG_S3, value));
        paimon.ifPresent(value -> selected.put(Format.PAIMON_S3, value));
        icebergOss.ifPresent(value -> selected.put(Format.ICEBERG_OSS, value));
        paimonOss.ifPresent(value -> selected.put(Format.PAIMON_OSS, value));
        if (selected.isEmpty()) return new Roles("", Map.of());
        var original = selected.values().iterator().next().verified();
        var qualifications = new HashMap<ExternalTableMetadataControl.Cohort,
                ExternalTableMetadataControl.Qualification>();
        selected.forEach((format, enrollment) -> {
            var verified = enrollment.verified();
            requireSameCoordinator(original, verified);
            var artifact = verified.externalMetadataArtifact().orElseThrow();
            qualifications.put(format.cohort, new ExternalTableMetadataControl.Qualification(format.cohort,
                    verified.observedArtifacts().coordinatorSha256(), artifact.qualificationEvidenceSha256(),
                    artifact.serviceArtifactSha256(), artifact.loaderClosureSha256(),
                    enrollment.totalObservationBytes()));
        });
        otherRoles.forEach(proof -> requireSameCoordinator(original, proof));
        return new Roles(original.observedArtifacts().coordinatorSha256(), Map.copyOf(qualifications));
    }

    private static void requireSameCoordinator(TrustedReleaseEvidence.VerifiedRole original,
            TrustedReleaseEvidence.VerifiedRole other) {
        if (!original.acceptance().release().equals(other.acceptance().release())
                || !Sha256Digests.equalSha256(original.observedArtifacts().coordinatorSha256(),
                        other.observedArtifacts().coordinatorSha256())) {
            throw new IllegalArgumentException("External metadata requires its same observed Coordinator release");
        }
    }

    private enum Format {
        ICEBERG_S3("iceberg", StorageType.S3, TrustedReleaseEvidence.Role.ICEBERG_EXTERNAL_METADATA),
        PAIMON_S3("paimon", StorageType.S3, TrustedReleaseEvidence.Role.PAIMON_EXTERNAL_METADATA),
        ICEBERG_OSS("iceberg", StorageType.OSS, TrustedReleaseEvidence.Role.ICEBERG_OSS_EXTERNAL_METADATA),
        PAIMON_OSS("paimon", StorageType.OSS, TrustedReleaseEvidence.Role.PAIMON_OSS_EXTERNAL_METADATA);

        private final ExternalTableMetadataControl.Cohort cohort;
        private final TrustedReleaseEvidence.Role role;

        Format(String provider, StorageType storage, TrustedReleaseEvidence.Role role) {
            this.cohort = new ExternalTableMetadataControl.Cohort(provider, storage);
            this.role = role;
        }

        private void requireRole(TrustedReleaseEvidence.VerifiedRole verified) {
            if (verified.acceptance().role() != role || !verified.acceptance().cohorts().equals(Set.of(name()))
                    || !verified.externalMetadataArtifact().orElseThrow().cohort().equals(name())) {
                throw new IllegalArgumentException("Expected independently signed exact external metadata role");
            }
        }
    }

    record Roles(String coordinatorArtifactSha256,
            Map<ExternalTableMetadataControl.Cohort, ExternalTableMetadataControl.Qualification> formats) {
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
            return new ExternalTableMetadataControl(coordinatorArtifactSha256, formats, dependencies);
        }
    }
}
