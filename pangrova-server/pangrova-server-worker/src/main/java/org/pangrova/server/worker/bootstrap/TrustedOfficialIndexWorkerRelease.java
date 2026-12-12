package org.pangrova.server.worker.bootstrap;

import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceOfficialIndexQualification;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;

/** Independent signed exact profiles for the original S3 official index Worker roles. */
@Internal
public record TrustedOfficialIndexWorkerRelease(Optional<TrustedReleaseEvidence.VerifiedRole> build,
        Optional<TrustedReleaseEvidence.VerifiedRole> observe,
        Optional<TrustedReleaseEvidence.VerifiedRole> read) {
    public TrustedOfficialIndexWorkerRelease {
        Objects.requireNonNull(build);
        Objects.requireNonNull(observe);
        Objects.requireNonNull(read);
    }

    /** Ordinary startup never supplies an official index qualification. */
    public static TrustedOfficialIndexWorkerRelease unavailable() {
        return new TrustedOfficialIndexWorkerRelease(Optional.empty(), Optional.empty(), Optional.empty());
    }

    List<TrustedReleaseEvidence.VerifiedRole> proofs() {
        return Stream.of(build, observe, read).flatMap(Optional::stream).toList();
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
        return LanceOfficialIndexQualification.fromCanonicalCohorts(role, acceptance.cohorts(),
                acceptance.acceptanceSha256(), proof.observedArtifacts().inventorySha256());
    }
}
