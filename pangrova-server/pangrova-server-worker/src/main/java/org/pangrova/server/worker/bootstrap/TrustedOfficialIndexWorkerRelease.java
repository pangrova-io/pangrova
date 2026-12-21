package org.pangrova.server.worker.bootstrap;

import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceOfficialIndexQualification;
import org.pangrova.protocol.catalog.LanceScalarIndexWorkerQualification;
import org.pangrova.protocol.catalog.LanceScalarIndexReadQualification;
import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.protocol.catalog.enums.LanceScalarIndexIdentityMode;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;

/** Independent signed exact profiles for the original index Worker roles. */
@Internal
public record TrustedOfficialIndexWorkerRelease(Optional<TrustedReleaseEvidence.VerifiedRole> build,
        Optional<TrustedReleaseEvidence.VerifiedRole> observe,
        Optional<TrustedReleaseEvidence.VerifiedRole> read,
        Optional<TrustedReleaseEvidence.VerifiedRole> scalar,
        Optional<TrustedReleaseEvidence.VerifiedRole> scalarRead) {
    public TrustedOfficialIndexWorkerRelease(Optional<TrustedReleaseEvidence.VerifiedRole> build,
            Optional<TrustedReleaseEvidence.VerifiedRole> observe,
            Optional<TrustedReleaseEvidence.VerifiedRole> read, Optional<TrustedReleaseEvidence.VerifiedRole> scalar) {
        this(build, observe, read, scalar, Optional.empty());
    }

    public TrustedOfficialIndexWorkerRelease(Optional<TrustedReleaseEvidence.VerifiedRole> build,
            Optional<TrustedReleaseEvidence.VerifiedRole> observe,
            Optional<TrustedReleaseEvidence.VerifiedRole> read) {
        this(build, observe, read, Optional.empty());
    }

    public TrustedOfficialIndexWorkerRelease {
        Objects.requireNonNull(build);
        Objects.requireNonNull(observe);
        Objects.requireNonNull(read);
        Objects.requireNonNull(scalar);
        Objects.requireNonNull(scalarRead);
    }

    /** Ordinary startup never supplies an official index qualification. */
    public static TrustedOfficialIndexWorkerRelease unavailable() {
        return new TrustedOfficialIndexWorkerRelease(Optional.empty(), Optional.empty(), Optional.empty());
    }

    List<TrustedReleaseEvidence.VerifiedRole> proofs() {
        return Stream.of(build, observe, read, scalar, scalarRead).flatMap(Optional::stream).toList();
    }

    Optional<LanceScalarIndexWorkerQualification> scalarQualification() {
        return scalar.map(proof -> {
            var acceptance = proof.acceptance();
            var role = switch (acceptance.role()) {
                case OFFICIAL_SCALAR_INDEX_BUILD -> LanceIndexQualificationRole.BUILD;
                case OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE -> LanceIndexQualificationRole.INDEPENDENT_OBSERVE;
                default -> throw new IllegalArgumentException("Expected an independent scalar Worker role");
            };
            var cohort = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarPublicationCohort(proof);
            var mode = switch (cohort.mode()) {
                case RESERVED -> LanceScalarIndexIdentityMode.RESERVED;
                case SDK_ASSIGNED -> LanceScalarIndexIdentityMode.SDK_ASSIGNED;
                case SDK_ASSIGNED_RESIDUAL -> LanceScalarIndexIdentityMode.SDK_ASSIGNED_RESIDUAL;
            };
            return new LanceScalarIndexWorkerQualification(role, acceptance.acceptanceSha256(),
                    proof.observedArtifacts().inventorySha256(), cohort.segments(), mode, cohort.provider());
        });
    }

    Optional<LanceScalarIndexReadQualification> scalarReadQualification() {
        return scalarRead.map(proof -> {
            var acceptance = proof.acceptance();
            var cohort = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarReadCohort(proof);
            var profile = switch (cohort.kind()) {
                case SINGLE -> NativeScalarIndexReadProfile.SINGLE;
                case OSS_SINGLE -> NativeScalarIndexReadProfile.OSS_SINGLE;
                case EXACT_TWO -> NativeScalarIndexReadProfile.EXACT_TWO;
                case EXACT_THREE -> NativeScalarIndexReadProfile.EXACT_THREE;
                case EXACT_TWO_RESIDUAL -> NativeScalarIndexReadProfile.EXACT_TWO_RESIDUAL;
            };
            return new LanceScalarIndexReadQualification(acceptance.acceptanceSha256(),
                    proof.observedArtifacts().inventorySha256(), profile);
        });
    }

    String searchWorkerId() {
        var ids = Stream.of(build, observe, read).flatMap(Optional::stream)
                .map(org.pangrova.server.bootstrap.VerifiedDatasetDeployment::searchWorkerId).distinct().toList();
        if (ids.size() != 1) throw new IllegalArgumentException("Expected a single registered search Worker");
        return ids.get(0);
    }

    List<LanceOfficialIndexQualification> qualifications() {
        return Stream.of(
                build.map(proof -> require(proof, TrustedReleaseRole.OFFICIAL_INDEX_BUILD,
                        LanceIndexQualificationRole.BUILD)),
                observe.map(proof -> require(proof, TrustedReleaseRole.OFFICIAL_INDEX_INDEPENDENT_OBSERVE,
                        LanceIndexQualificationRole.INDEPENDENT_OBSERVE)),
                read.map(proof -> require(proof, TrustedReleaseRole.OFFICIAL_INDEX_SELECTED_READ,
                        LanceIndexQualificationRole.SELECTED_READ)))
                .flatMap(Optional::stream).toList();
    }

    private static LanceOfficialIndexQualification require(TrustedReleaseEvidence.VerifiedRole proof,
            TrustedReleaseRole expected, LanceIndexQualificationRole role) {
        var acceptance = proof.acceptance();
        if (acceptance.role() != expected) {
            throw new IllegalArgumentException("Expected a separate original official index role acceptance");
        }
        var profiles = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.searchProfiles(proof,
                org.pangrova.server.bootstrap.VerifiedDatasetDeployment.searchWorkerId(proof));
        return LanceOfficialIndexQualification.fromCanonicalCohorts(role, profiles,
                acceptance.acceptanceSha256(), proof.observedArtifacts().inventorySha256());
    }
}
