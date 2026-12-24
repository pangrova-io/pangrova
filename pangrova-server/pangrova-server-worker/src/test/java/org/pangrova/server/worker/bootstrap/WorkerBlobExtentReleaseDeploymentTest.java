package org.pangrova.server.worker.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real test-only Ed25519 signature and artifact paths; not a production Native qualification. */
class WorkerBlobExtentReleaseDeploymentTest {
    @Test
    void standaloneExtentDoesNotEnterGenericDatasetStartupAndStillVerifiesOwnArtifact(@TempDir Path root)
            throws Exception {
        Path coordinator = Files.writeString(root.resolve("coordinator"), "original coordinator");
        Path worker = Files.writeString(root.resolve("worker"), "original worker");
        Path nativeLibrary = Files.writeString(root.resolve("native"), "original ABI49 library");
        Path inventory = Files.writeString(root.resolve("inventory"), "original tested inventory");
        Path report = Files.writeString(root.resolve("report"), "test-only exact source acceptance");
        var release = new TrustedReleaseEvidence.Release("e".repeat(40), "fixture", "linux-x86_64", "49", "1");
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(nativeLibrary), digest(inventory));
        String cohort = "LANCE:S3:BLOB_EXTENT_ABI49_V1:" + "a".repeat(64);
        var acceptance = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.LANCE_BLOB_EXTENT_PACK,
                release, artifacts, "fixture", digest(report), Set.of(cohort));
        var keyPair = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        Path key = Files.write(root.resolve("key"), keyPair.getPublic().getEncoded());
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(keyPair.getPrivate());
        signer.update(acceptance.canonicalPayload());
        Path manifest = root.resolve("release.json");
        JsonMapperFactory.create().writeValue(manifest.toFile(), Map.of("version", 1, "release", release,
                "workerArtifact", worker.toString(), "nativeLibrary", nativeLibrary.toString(),
                "registeredWorkerInventory", inventory.toString(), "proofs", List.of(Map.of(
                        "acceptance", acceptance, "signature", Base64.getEncoder().encodeToString(signer.sign()),
                        "report", report.toString()))));
        String[] args = {"--lance-blob-extent-trust-key", key.toString(),
                "--lance-blob-extent-release", manifest.toString(),
                "--lance-blob-extent-coordinator-artifact", coordinator.toString()};

        var generic = WorkerDatasetReleaseDeployment.loadForStartup(args,
                () -> { throw new AssertionError("Standalone extent must not stage generic Dataset enrollment"); });
        assertThat(generic.retainedBlob()).isEmpty();
        assertThat(generic.blobFlightEnrollment("worker")).isEmpty();
        var role = WorkerBlobExtentReleaseDeployment.load(args, worker).orElseThrow();
        assertThat(role.cohort()).isEqualTo(cohort);
        assertThat(role.acceptanceSha256()).isEqualTo(digest(report));
        assertThat(role.inventorySha256()).isEqualTo(digest(inventory));
        assertThat(WorkerBlobExtentReleaseDeployment.load(new String[0], worker)).isEmpty();
        assertThatThrownBy(() -> WorkerBlobExtentReleaseDeployment.load(
                java.util.Arrays.copyOf(args, 4), worker)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WorkerBlobExtentReleaseDeployment.load(new String[]{
                "--lance-blob-extent-coordinator-artifact", coordinator.toString()}, worker))
                .isInstanceOf(IllegalArgumentException.class);
        var replacement = Files.writeString(root.resolve("replacement"), "original worker");
        assertThatThrownBy(() -> WorkerBlobExtentReleaseDeployment.load(args, replacement))
                .isInstanceOf(java.security.GeneralSecurityException.class);
    }

    private static String digest(Path path) throws Exception {
        return Sha256Digests.sha256Hex(Files.readAllBytes(path));
    }
}
