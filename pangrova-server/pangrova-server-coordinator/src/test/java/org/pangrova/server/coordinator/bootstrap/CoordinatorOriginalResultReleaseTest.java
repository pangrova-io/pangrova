package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoordinatorOriginalResultReleaseTest {
    @TempDir Path directory;

    @Test
    void noEvidenceLeavesTheRoleDisabled() throws Exception {
        var coordinator = fixture("coordinator");
        assertThat(CoordinatorOriginalResultRelease.load(new String[0], coordinator)).isEmpty();
        assertThatThrownBy(() -> CoordinatorOriginalResultRelease.load(
                new String[] {"--original-result-trust-key", coordinator.toString()}, coordinator))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void onlyTheSignedOriginalResultRoleAndActualArtifactCanInstall() throws Exception {
        var coordinator = fixture("coordinator");
        var worker = fixture("worker");
        var nativeLibrary = fixture("native");
        var inventory = fixture("inventory");
        var report = fixture("report");
        var release = new TrustedReleaseEvidence.Release("a".repeat(40), "fixture", "linux-x86_64", "1", "1");
        var artifacts = new TrustedReleaseEvidence.Artifacts(
                digest(coordinator), digest(worker), digest(nativeLibrary), digest(inventory));
        var original = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.REMOTE_ORIGINAL_RESULT_CONTINUATION,
                release, artifacts, "fixture-recovery", digest(report), Set.of("REMOTE:ORIGINAL_OUTPUT_V1:pangrova"));
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        signer.update(original.canonicalPayload());
        var key = Files.write(directory.resolve("key"), keys.getPublic().getEncoded());
        var manifest = directory.resolve("deployment.json");
        JsonMapperFactory.shared().writeValue(manifest.toFile(), Map.of("version", 1, "release", release,
                "workerArtifact", worker.toString(), "nativeLibrary", nativeLibrary.toString(),
                "registeredWorkerInventory", inventory.toString(), "proofs", List.of(Map.of(
                        "acceptance", original, "report", report.toString(),
                        "signature", Base64.getEncoder().encodeToString(signer.sign())))));
        var args = new String[] {"--original-result-trust-key", key.toString(),
                "--original-result-release", manifest.toString()};
        var installed = CoordinatorOriginalResultRelease.load(args, coordinator).orElseThrow();
        assertThat(installed.providerId()).isEqualTo("pangrova");
        assertThat(installed.proof().observedArtifacts()).isEqualTo(artifacts);
        Files.writeString(nativeLibrary, "another Native release");
        assertThatThrownBy(() -> CoordinatorOriginalResultRelease.load(args, coordinator))
                .isInstanceOf(GeneralSecurityException.class);
    }

    private Path fixture(String role) throws Exception {
        return Files.writeString(directory.resolve(role), "fixture-" + role);
    }

    private static String digest(Path path) throws Exception {
        return Sha256Digests.sha256Hex(Files.readAllBytes(path));
    }
}
