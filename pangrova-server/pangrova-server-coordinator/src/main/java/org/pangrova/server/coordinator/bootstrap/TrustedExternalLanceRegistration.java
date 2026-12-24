package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Independent metadata-only external Lance release, with a deployment-owned explicit total I/O budget. */
@Internal
public record TrustedExternalLanceRegistration(Optional<TrustedReleaseEvidence.VerifiedRole> acceptance,
        long totalObservationBytes, Optional<OssEvidence> oss) {
    public TrustedExternalLanceRegistration(Optional<TrustedReleaseEvidence.VerifiedRole> acceptance,
            long totalObservationBytes) {
        this(acceptance, totalObservationBytes, Optional.empty());
    }

    public TrustedExternalLanceRegistration {
        Objects.requireNonNull(acceptance);
        Objects.requireNonNull(oss);
        if (acceptance.isPresent() ? totalObservationBytes < 2 : totalObservationBytes != 0) {
            throw new IllegalArgumentException(
                    "External Lance registration requires its explicit bounded release grant");
        }
    }

    /** The original signed registration release and observation grant remain independent from read enrollment. */
    static TrustedExternalLanceRegistration load(String[] args, java.nio.file.Path coordinator)
            throws java.io.IOException, java.security.GeneralSecurityException {
        var key = org.pangrova.server.bootstrap.VerifiedRoleDeployment.argument(
                args, "--external-lance-trust-key");
        var manifest = org.pangrova.server.bootstrap.VerifiedRoleDeployment.argument(
                args, "--external-lance-release");
        var grant = org.pangrova.server.bootstrap.VerifiedRoleDeployment.argument(
                args, "--external-lance-observation-budget");
        if (key.isEmpty() && manifest.isEmpty() && grant.isEmpty()) return unavailable();
        if (key.isEmpty() || manifest.isEmpty() || grant.isEmpty()) {
            throw new IllegalArgumentException("External Lance registration lacks its signed release or budget");
        }
        var evidence = org.pangrova.server.bootstrap.VerifiedRoleDeployment.verifiedExternalLanceOss(
                key.orElseThrow(), manifest.orElseThrow(), coordinator);
        return new TrustedExternalLanceRegistration(Optional.empty(), 0, Optional.of(new OssEvidence(evidence,
                TrustedExternalTableMetadataRelease.readObservationBudget(grant.orElseThrow()))));
    }

    public static TrustedExternalLanceRegistration unavailable() {
        return new TrustedExternalLanceRegistration(Optional.empty(), 0);
    }

    /** Independently verified opt-in evidence for the OSS metadata-only role, not an S3 or data-read credential. */
    public record OssEvidence(TrustedReleaseEvidence.VerifiedRole acceptance, long totalObservationBytes) {
        public OssEvidence {
            Objects.requireNonNull(acceptance);
            if (totalObservationBytes < 2) {
                throw new IllegalArgumentException("External Lance OSS requires its explicit bounded release grant");
            }
        }
    }

    Optional<Enrollment> resolve(TrustedCoordinatorRelease release) {
        return acceptance.map(proof -> resolve(release, proof, StorageType.S3, totalObservationBytes));
    }

    List<Enrollment> resolveRoles(TrustedCoordinatorRelease release) {
        var ossRole = oss.map(evidence ->
                resolve(release, evidence.acceptance(), StorageType.OSS, evidence.totalObservationBytes()));
        return java.util.stream.Stream.concat(resolve(release).stream(), ossRole.stream()).toList();
    }

    private static Enrollment resolve(TrustedCoordinatorRelease release, TrustedReleaseEvidence.VerifiedRole proof,
            StorageType storage, long totalObservationBytes) {
        var signed = proof.acceptance();
        var role = storage == StorageType.S3 ? TrustedReleaseRole.LANCE_EXTERNAL_REGISTRATION
                : TrustedReleaseRole.LANCE_OSS_EXTERNAL_REGISTRATION;
        if (signed.role() != role || !signed.cohorts().equals(Set.of(storage.name()))) {
            throw new IllegalArgumentException("Expected independent original external Lance storage acceptance");
        }
        var datasets = release.datasets();
        var events = release.realtimeEvents();
        var external = release.externalRegistration();
        var otherRoles = List.of(release.synchronous(), release.retainedHistory(), datasets.physicalVector(),
                datasets.terminalExport(), datasets.computeExport(), datasets.publicMaterialized(),
                datasets.typedMaterialized(),
                events.initializeS3(), events.initializeOss(), events.publishS3(), release.generatedSource(),
                external.acceptance(), external.oss().map(OssEvidence::acceptance));
        otherRoles.stream().flatMap(Optional::stream).forEach(other -> requireSameCoordinator(proof, other));
        var qualification = new ExternalLanceReleaseAuthority.Qualification(signed.artifacts().coordinatorSha256(),
                signed.acceptanceSha256(), proof.observedArtifacts().inventorySha256(), storage);
        return new Enrollment(proof.observedArtifacts().coordinatorSha256(), qualification, totalObservationBytes);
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
            controls.installExternalRegistration(qualification.storage(),
                    new ExternalLanceReleaseAuthority(observedCoordinatorSha256,
                            qualification, new ExternalLanceReleaseAuthority.Limits(totalObservationBytes,
                                    queryTimeout), dependencies, clock));
        }
    }
}
