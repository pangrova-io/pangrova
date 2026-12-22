package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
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

/** Ordinary positive test evidence for the distinct private startup mapping, not release qualification. */
class TrustedLanceGeneratedReleaseBootstrapTest {
    @Test
    void independentS3GeneratedSourceCarriesItsOwnSignedEvidence(@TempDir Path root) throws Exception {
        var worker = TestWorkerInfoBuilder.active("generated-source", "worker-a", 8080, 9090);
        var release = new TrustedReleaseEvidence.Release("a".repeat(40), "generated-fixture",
                "linux-x86_64", "7", "1");
        Path coordinator = Files.writeString(root.resolve("coordinator"), "fixture coordinator");
        Path workerArtifact = Files.writeString(root.resolve("worker"), "fixture worker");
        Path nativeArtifact = Files.writeString(root.resolve("native"), "fixture native");
        Path inventory = Files.write(root.resolve("inventory"), worker.capabilityInventory().toByteArray());
        Path report = Files.writeString(root.resolve("report"), "fixture independent generated-source observation");
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(workerArtifact),
                digest(nativeArtifact), digest(inventory));
        var acceptance = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.LANCE_GENERATED_SOURCE,
                release, artifacts, "fixture-generated-source", digest(report), Set.of("S3"));
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signature = Signature.getInstance("Ed25519");
        signature.initSign(keys.getPrivate());
        signature.update(acceptance.canonicalPayload());
        var verified = TrustedReleaseEvidence.verify(keys.getPublic(), acceptance, signature.sign(),
                new TrustedReleaseEvidence.Observation(release, coordinator, workerArtifact, nativeArtifact,
                        inventory, report));
        var trusted = new TrustedCoordinatorRelease(Optional.empty(), TrustedDatasetRelease.unavailable(),
                Optional.empty(), TrustedRealtimeEventRelease.unavailable(), Optional.of(verified));
        var role = PangrovaCoordinatorMain.generatedSourcePolicy(verified, trusted);
        assertThat(role.observedCoordinatorSha256()).isEqualTo(artifacts.coordinatorSha256());
        assertThat(role.qualification().acceptanceEvidenceSha256()).isEqualTo(acceptance.acceptanceSha256());
        assertThat(role.qualification().nativeInventorySha256()).isEqualTo(artifacts.inventorySha256());
        assertThat(role.qualification().supportsInventory(worker.capabilityInventory())).isTrue();
        assertThat(CoordinatorQueryReleasePolicies.unavailable().generatedSource()).isEmpty();
        var config = CoordinatorBootstrapConfig.withDefaults("generated-source-fixture", 0);
        assertThat(PangrovaCoordinatorMain.configuredBootstrap(PangrovaConfiguration.fromYaml(Map.of()), config,
                Optional.empty(), Optional.empty(), trusted).isStarted()).isFalse();
    }

    private static String digest(Path path) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path)));
    }
}
