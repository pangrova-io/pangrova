package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.server.bootstrap.GeneratedAnnModelMeasurement;
import org.pangrova.server.bootstrap.GeneratedAnnModelMeasurement.Report;
import org.pangrova.server.bootstrap.GeneratedAnnModelMeasurement.Scope;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.Acceptance;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.Artifacts;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.Observation;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.Release;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Instant;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeneratedAnnModelMeasurementTest {
    private static final long START = 1_800_000_000L;

    @Test
    void independentlySignedObservationRequiresExactScopeEpochTimeAndObservedInventory(@TempDir Path directory)
            throws Exception {
        var scope = scope("tenant-1");
        var report = new Report(scope, digest("a"), START, START + 120, 17, true);
        var verified = issueTestOnly(directory, report);
        var inventory = verified.observedArtifacts().inventorySha256();
        var time = Instant.ofEpochSecond(START + 1);
        assertThat(GeneratedAnnModelMeasurement.require(verified, scope, 17, inventory, time)).isEqualTo(report);
        assertThatThrownBy(() -> GeneratedAnnModelMeasurement.require(verified, scope("other"), 17, inventory, time))
                .hasMessageContaining("stale or differs");
        assertThatThrownBy(() -> GeneratedAnnModelMeasurement.require(verified, scope, 18, inventory, time))
                .hasMessageContaining("stale or differs");
        assertThatThrownBy(() -> GeneratedAnnModelMeasurement.require(verified, scope, 17, digest("8"), time))
                .hasMessageContaining("stale or differs");
        assertThatThrownBy(() -> GeneratedAnnModelMeasurement.require(verified, scope, 17, inventory,
                Instant.ofEpochSecond(START + 120))).hasMessageContaining("stale or differs");
    }

    @Test
    void aSignedButDifferentLoadedArtifactIsNotTheOriginalModel(@TempDir Path directory) throws Exception {
        var scope = scope("tenant-1");
        var verified = issueTestOnly(directory, new Report(scope, digest("9"), START, START + 120, 17, true));
        assertThatThrownBy(() -> GeneratedAnnModelMeasurement.require(verified, scope, 17,
                verified.observedArtifacts().inventorySha256(), Instant.ofEpochSecond(START)))
                .hasMessageContaining("loaded artifact differs");
        assertThatThrownBy(() -> new Report(scope, digest("a"), START, START + 120, 17, false))
                .hasMessageContaining("fresh model artifact observation");
    }

    private static TrustedReleaseEvidence.VerifiedRole issueTestOnly(Path directory, Report report) throws Exception {
        byte[] model = org.pangrova.common.json.JsonMapperFactory.create().writeValueAsBytes(report);
        Path reportFile = Files.write(directory.resolve("report.json"), model);
        byte[] packaged = {1, 4, 7};
        Path artifact = Files.write(directory.resolve("packaged"), packaged);
        String observed = Sha256Digests.sha256Hex(packaged);
        String measurement = Sha256Digests.sha256Hex(model);
        var release = new Release("1".repeat(40), "fixture-release", "linux-x86_64", "1", "1");
        var acceptance = new Acceptance(TrustedReleaseRole.GENERATED_ANN_MODEL_ARTIFACT, release,
                new Artifacts(observed, observed, observed, observed), "test-only", measurement,
                Set.of("GENERATED_ANN:MEASURED_MODEL_V1:" + measurement));
        var issuer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(issuer.getPrivate());
        signer.update(acceptance.canonicalPayload());
        var observedFiles = new Observation(release, artifact, artifact, artifact, artifact, reportFile);
        byte[] signature = signer.sign();
        var unauthorized = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        assertThatThrownBy(() -> TrustedReleaseEvidence.verify(
                unauthorized.getPublic(), acceptance, signature, observedFiles)).hasMessageContaining("signature");
        var verified = TrustedReleaseEvidence.verify(issuer.getPublic(), acceptance, signature, observedFiles);
        Files.write(reportFile, new byte[] {1, 2, 3});
        assertThatThrownBy(() -> TrustedReleaseEvidence.verify(
                issuer.getPublic(), acceptance, signature, observedFiles)).isInstanceOf(
                        java.security.GeneralSecurityException.class);
        return verified;
    }

    private static Scope scope(String tenant) {
        return new Scope(tenant, "cat", digest("b"), "cat.schema.items", "42", "embedding", "generated",
                digest("c"), digest("d"), "embedding-model", "incarnation", 7, "sha256:" + digest("a"), digest("e"));
    }

    private static String digest(String digit) { return digit.repeat(64); }
}
