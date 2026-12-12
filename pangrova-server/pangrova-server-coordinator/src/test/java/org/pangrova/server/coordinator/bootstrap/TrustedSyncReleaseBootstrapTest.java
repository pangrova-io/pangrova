package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercises real signature verification and the existing typed startup composition, with fixture evidence only. */
class TrustedSyncReleaseBootstrapTest {

    @Test
    void verifiedIndependentSyncRoleReachesOriginalBootstrap(@TempDir Path directory) throws Exception {
        var release = new TrustedReleaseEvidence.Release("a".repeat(40), "candidate-fixture",
                "linux-x86_64", "1", "1");
        Path coordinator = Files.writeString(directory.resolve("coordinator"), "fixture coordinator role");
        Path worker = Files.writeString(directory.resolve("worker"), "fixture worker role");
        Path nativeArtifact = Files.writeString(directory.resolve("native"), "fixture native bytes");
        Path inventory = Files.writeString(directory.resolve("inventory"), "fixture worker advertisement");
        Path report = Files.writeString(directory.resolve("report"), "fixture same-release positive role report");
        var observed = new TrustedReleaseEvidence.Observation(release, coordinator, worker, nativeArtifact,
                inventory, report);
        var identities = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(nativeArtifact), digest(inventory));
        var accepted = new TrustedReleaseEvidence.Acceptance(
                TrustedReleaseRole.SYNCHRONOUS_GENERATED_WRITE, release, identities,
                "fixture-sync-positive", digest(report), Set.of("ICEBERG", "PAIMON"));

        // A test-only, ephemeral acceptance authority. Nothing here signs or qualifies a real release.
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        signer.update(accepted.canonicalPayload());
        var verified = TrustedReleaseEvidence.verify(keys.getPublic(), accepted, signer.sign(), observed);
        assertThat(verified.acceptance()).isEqualTo(accepted);
        assertThat(verified.observedArtifacts()).isEqualTo(identities);
        assertThat(PangrovaCoordinatorMain.synchronousPolicy(verified)).isNotNull();

        var config = CoordinatorBootstrapConfig.withDefaults("trusted-sync", 0);
        var configuration = PangrovaConfiguration.fromYaml(Map.of());
        assertThat(PangrovaCoordinatorMain.configuredBootstrap(configuration, config, Optional.empty(),
                Optional.empty(), Optional.of(verified)).isStarted()).isFalse();
        assertThat(PangrovaCoordinatorMain.configuredBootstrap(configuration, config).isStarted()).isFalse();
    }

    private static String digest(Path fixture) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(fixture)));
    }
}
