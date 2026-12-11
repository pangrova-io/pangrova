package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;

import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

/** Two independent fixed-format roles from the existing trusted deployment owner, never ordinary configuration. */
@Internal
public record TrustedExternalTableMetadataRelease(Optional<Enrollment> iceberg, Optional<Enrollment> paimon) {
    public TrustedExternalTableMetadataRelease {
        Objects.requireNonNull(iceberg);
        Objects.requireNonNull(paimon);
        iceberg.ifPresent(value -> Format.ICEBERG.requireRole(value.verified()));
        paimon.ifPresent(value -> Format.PAIMON.requireRole(value.verified()));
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
        iceberg.ifPresent(value -> selected.put(Format.ICEBERG, value));
        paimon.ifPresent(value -> selected.put(Format.PAIMON, value));
        if (selected.isEmpty()) return new Roles("", Map.of());
        var original = selected.values().iterator().next().verified();
        var qualifications = new HashMap<String, ExternalTableMetadataControl.Qualification>();
        selected.forEach((format, enrollment) -> {
            var verified = enrollment.verified();
            requireSameCoordinator(original, verified);
            var artifact = verified.externalMetadataArtifact().orElseThrow();
            qualifications.put(format.provider, new ExternalTableMetadataControl.Qualification(format.provider,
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
        ICEBERG("iceberg", "ICEBERG_S3", TrustedReleaseEvidence.Role.ICEBERG_EXTERNAL_METADATA),
        PAIMON("paimon", "PAIMON_S3", TrustedReleaseEvidence.Role.PAIMON_EXTERNAL_METADATA);

        private final String provider;
        private final String cohort;
        private final TrustedReleaseEvidence.Role role;

        Format(String provider, String cohort, TrustedReleaseEvidence.Role role) {
            this.provider = provider;
            this.cohort = cohort;
            this.role = role;
        }

        private void requireRole(TrustedReleaseEvidence.VerifiedRole verified) {
            if (verified.acceptance().role() != role || !verified.acceptance().cohorts().equals(Set.of(cohort))
                    || !verified.externalMetadataArtifact().orElseThrow().cohort().equals(cohort)) {
                throw new IllegalArgumentException("Expected independently signed exact external metadata role");
            }
        }
    }

    record Roles(String coordinatorArtifactSha256, Map<String, ExternalTableMetadataControl.Qualification> formats) {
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
