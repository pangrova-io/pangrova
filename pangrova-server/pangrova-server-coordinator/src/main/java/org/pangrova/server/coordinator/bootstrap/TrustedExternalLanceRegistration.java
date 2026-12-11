package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Independent metadata-only external Lance release, with a deployment-owned explicit total I/O budget. */
@Internal
public record TrustedExternalLanceRegistration(Optional<TrustedReleaseEvidence.VerifiedRole> acceptance,
        long totalObservationBytes) {
    public TrustedExternalLanceRegistration {
        Objects.requireNonNull(acceptance);
        if (acceptance.isPresent() ? totalObservationBytes < 2 : totalObservationBytes != 0) {
            throw new IllegalArgumentException(
                    "External Lance registration requires its explicit bounded release grant");
        }
    }

    public static TrustedExternalLanceRegistration unavailable() {
        return new TrustedExternalLanceRegistration(Optional.empty(), 0);
    }

    Optional<Enrollment> resolve(TrustedCoordinatorRelease release) {
        return acceptance.map(proof -> {
            var signed = proof.acceptance();
            if (signed.role() != TrustedReleaseEvidence.Role.LANCE_EXTERNAL_REGISTRATION
                    || !signed.cohorts().equals(Set.of("S3"))) {
                throw new IllegalArgumentException("Expected independent original S3 external Lance acceptance");
            }
            var datasets = release.datasets();
            var events = release.realtimeEvents();
            var otherRoles = List.of(release.synchronous(), release.retainedHistory(), datasets.physicalVector(),
                    datasets.terminalExport(), datasets.computeExport(), datasets.publicMaterialized(),
                    events.initializeS3(), events.initializeOss(), events.publishS3(), release.generatedSource());
            otherRoles.stream().flatMap(Optional::stream).forEach(other -> requireSameCoordinator(proof, other));
            var qualification = new ExternalLanceReleaseAuthority.Qualification(signed.artifacts().coordinatorSha256(),
                    signed.acceptanceSha256(), proof.observedArtifacts().inventorySha256());
            return new Enrollment(proof.observedArtifacts().coordinatorSha256(), qualification, totalObservationBytes);
        });
    }

    private static void requireSameCoordinator(TrustedReleaseEvidence.VerifiedRole original,
            TrustedReleaseEvidence.VerifiedRole other) {
        if (!original.acceptance().release().equals(other.acceptance().release())
                || !Sha256Digests.equalSha256(original.observedArtifacts().coordinatorSha256(),
                        other.observedArtifacts().coordinatorSha256())) {
            throw new IllegalArgumentException("External registration requires the same observed Coordinator release");
        }
    }

    record Enrollment(String observedCoordinatorSha256, ExternalLanceReleaseAuthority.Qualification qualification,
            long totalObservationBytes) {
        void requireDeployment(CoordinatorBootstrapConfig config, boolean durableOwner) {
            if (!durableOwner || !config.securityEnabled() || config.securityConfig() == null
                    || !config.securityConfig().authenticatesClients()
                    || config.transport().fileCustodyPeerRoster().isEmpty()
                    || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
                throw new IllegalStateException(
                        "External registration requires its authenticated original query owner");
            }
        }

        void install(NativeDatasetControlBootstrap controls, Duration queryTimeout,
                ExternalLanceReleaseAuthority.Dependencies dependencies, Clock clock) {
            controls.installExternalRegistration(new ExternalLanceReleaseAuthority(observedCoordinatorSha256,
                    qualification, new ExternalLanceReleaseAuthority.Limits(totalObservationBytes, queryTimeout),
                    dependencies, clock));
        }
    }
}
