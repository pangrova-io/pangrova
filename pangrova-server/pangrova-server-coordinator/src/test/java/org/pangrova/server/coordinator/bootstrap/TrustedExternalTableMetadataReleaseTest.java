package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class TrustedExternalTableMetadataReleaseTest {
    @TempDir Path directory;

    @Test
    void resolvesTwoIndependentlySignedExactPluginRolesAndKeepsOrdinaryMetadataUnavailable() throws Exception {
        var coordinator = file("coordinator");
        var worker = file("worker");
        var nativeArtifact = file("native");
        var inventory = file("inventory");
        var key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var release = new TrustedReleaseEvidence.Release("a".repeat(40), "v-test", "linux-x86_64", "101", "1");
        var iceberg = acceptance(key, release, coordinator, worker, nativeArtifact, inventory,
                TrustedReleaseEvidence.Role.ICEBERG_EXTERNAL_METADATA, "ICEBERG_S3");
        var paimon = acceptance(key, release, coordinator, worker, nativeArtifact, inventory,
                TrustedReleaseEvidence.Role.PAIMON_EXTERNAL_METADATA, "PAIMON_S3");
        var roles = new TrustedExternalTableMetadataRelease(
                Optional.of(new TrustedExternalTableMetadataRelease.Enrollment(iceberg, 8_192)),
                Optional.of(new TrustedExternalTableMetadataRelease.Enrollment(paimon, 4_096)))
                .resolve(Stream.empty());
        assertThat(roles.present()).isTrue();
        assertThat(roles.formats()).containsOnlyKeys("iceberg", "paimon");
        assertThat(roles.formats().get("iceberg").totalObservationBytes()).isEqualTo(8_192);
        assertThat(roles.formats().get("paimon").totalObservationBytes()).isEqualTo(4_096);
        assertThat(roles.formats().get("iceberg").serviceArtifactSha256())
                .isEqualTo(Sha256Digests.sha256Hex("ICEBERG_S3-provider"));
        assertThat(roles.formats().get("paimon").loaderClosureSha256())
                .isEqualTo(Sha256Digests.sha256Hex("PAIMON_S3-closure"));
        assertThat(TrustedExternalTableMetadataRelease.unavailable().resolve(Stream.empty()).present()).isFalse();
    }

    private TrustedReleaseEvidence.VerifiedRole acceptance(KeyPair key, TrustedReleaseEvidence.Release release,
            Path coordinator, Path worker, Path nativeArtifact, Path inventory,
            TrustedReleaseEvidence.Role role, String cohort) throws Exception {
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(nativeArtifact), digest(inventory));
        var report = directory.resolve(cohort + ".manifest");
        Files.writeString(report, """
                pangrova-external-metadata-artifact-acceptance-v1
                cohort=%s
                plugin_artifact_sha256=%s
                plugin_closure_sha256=%s
                qualification_evidence_sha256=%s
                """.formatted(cohort, Sha256Digests.sha256Hex(cohort + "-provider"),
                Sha256Digests.sha256Hex(cohort + "-closure"), Sha256Digests.sha256Hex(cohort + "-real-suite")));
        var accepted = new TrustedReleaseEvidence.Acceptance(role, release, artifacts,
                "normal-external-metadata-fixture", digest(report), Set.of(cohort));
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(key.getPrivate());
        signer.update(accepted.canonicalPayload());
        return TrustedReleaseEvidence.verify(key.getPublic(), accepted, signer.sign(),
                new TrustedReleaseEvidence.Observation(release, coordinator, worker, nativeArtifact, inventory, report));
    }

    private Path file(String name) throws Exception {
        return Files.writeString(directory.resolve(name), "normal-fixture-" + name);
    }

    private static String digest(Path path) throws Exception {
        return Sha256Digests.sha256Hex(Files.readAllBytes(path));
    }
}
