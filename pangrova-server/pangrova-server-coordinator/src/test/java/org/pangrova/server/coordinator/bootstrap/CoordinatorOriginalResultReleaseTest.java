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
        var originalProof = Map.of("acceptance", original, "report", report.toString(),
                "signature", Base64.getEncoder().encodeToString(signer.sign()));
        writeManifest(manifest, release, worker, nativeLibrary, inventory, List.of(originalProof));
        var args = new String[] {"--original-result-trust-key", key.toString(),
                "--original-result-release", manifest.toString()};
        var installed = CoordinatorOriginalResultRelease.load(args, coordinator).orElseThrow();
        assertThat(installed.providerId()).isEqualTo("pangrova");
        assertThat(installed.proof().observedArtifacts()).isEqualTo(artifacts);
        var originalOutput = java.util.Optional.of(installed);
        assertThat(CoordinatorOriginalAdaptiveRelease.load(new String[0], coordinator, originalOutput)).isEmpty();
        var adaptiveArgs = new String[] {"--original-adaptive-trust-key", key.toString(),
                "--original-adaptive-release", manifest.toString()};
        assertThatThrownBy(() -> CoordinatorOriginalAdaptiveRelease.load(adaptiveArgs, coordinator, originalOutput))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CoordinatorOriginalAdaptiveRelease.load(
                adaptiveArgs, coordinator, java.util.Optional.empty())).isInstanceOf(IllegalArgumentException.class);
        var compute = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.REMOTE_ORIGINAL_ADAPTIVE_CONTINUATION,
                release, artifacts, "fixture-compute-recovery", digest(report),
                Set.of("REMOTE:ORIGINAL_UNISSUED_COMPUTE_V1:pangrova"));
        var computeSignature = Signature.getInstance("Ed25519");
        computeSignature.initSign(keys.getPrivate());
        computeSignature.update(compute.canonicalPayload());
        var computeProof = Map.of("acceptance", compute, "report", report.toString(),
                "signature", Base64.getEncoder().encodeToString(computeSignature.sign()));
        writeManifest(manifest, release, worker, nativeLibrary, inventory, List.of(originalProof, computeProof));
        assertThatThrownBy(() -> CoordinatorOriginalResultRelease.load(args, coordinator))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid role deployment version or proof count");
        assertThatThrownBy(() -> CoordinatorOriginalAdaptiveRelease.load(adaptiveArgs, coordinator, originalOutput))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid role deployment version or proof count");

        var computeManifest = directory.resolve("compute-deployment.json");
        writeManifest(manifest, release, worker, nativeLibrary, inventory, List.of(originalProof));
        writeManifest(computeManifest, release, worker, nativeLibrary, inventory, List.of(computeProof));
        adaptiveArgs[3] = computeManifest.toString();
        var wrongRoleArgs = new String[] {"--original-result-trust-key", key.toString(),
                "--original-result-release", computeManifest.toString()};
        assertThatThrownBy(() -> CoordinatorOriginalResultRelease.load(wrongRoleArgs, coordinator))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(CoordinatorOriginalResultRelease.load(args, coordinator).orElseThrow().providerId())
                .isEqualTo("pangrova");
        var adaptive = CoordinatorOriginalAdaptiveRelease.load(adaptiveArgs, coordinator, originalOutput).orElseThrow();
        assertThat(adaptive.output()).isSameAs(installed);
        assertThat(adaptive.proof().acceptance()).isEqualTo(compute);
        Files.writeString(nativeLibrary, "another Native release");
        assertThatThrownBy(() -> CoordinatorOriginalAdaptiveRelease.load(adaptiveArgs, coordinator, originalOutput))
                .isInstanceOf(GeneralSecurityException.class);
    }

    private static void writeManifest(Path path, TrustedReleaseEvidence.Release release, Path worker,
            Path nativeLibrary, Path inventory, List<? extends Map<String, ?>> proofs) throws Exception {
        JsonMapperFactory.shared().writeValue(path.toFile(), Map.of("version", 1, "release", release,
                "workerArtifact", worker.toString(), "nativeLibrary", nativeLibrary.toString(),
                "registeredWorkerInventory", inventory.toString(), "proofs", proofs));
    }

    private Path fixture(String role) throws Exception {
        return Files.writeString(directory.resolve(role), "fixture-" + role);
    }

    private static String digest(Path path) throws Exception {
        return Sha256Digests.sha256Hex(Files.readAllBytes(path));
    }
}
