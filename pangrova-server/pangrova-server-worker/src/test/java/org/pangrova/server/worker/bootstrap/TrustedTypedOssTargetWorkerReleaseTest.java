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

class TrustedTypedOssTargetWorkerReleaseTest {
    @Test
    void signedProviderPairEnablesOnlyNamedWorkerAndExactRunningArtifact(@TempDir Path root) throws Exception {
        var release = new TrustedReleaseEvidence.Release("f".repeat(40), "typed-oss-worker",
                "linux-x86_64", "9", "1");
        var coordinator = Files.writeString(root.resolve("coordinator"), "fixture coordinator");
        var worker = Files.writeString(root.resolve("worker"), "fixture worker");
        var library = Files.writeString(root.resolve("native"), "fixture native");
        var inventory = Files.writeString(root.resolve("inventory"), "fixture Native inventory");
        var report = Files.writeString(root.resolve("report"), "synthetic qualification fixture");
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(library), digest(inventory));
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var key = Files.write(root.resolve("key.der"), keys.getPublic().getEncoded());
        var role = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED,
                release, artifacts, "typed-worker", digest(report),
                Set.of("ICEBERG:S3:OSS:INDEPENDENT_TARGET_V2:worker-1", "LANCE:S3:OSS:INDEPENDENT_TARGET_V2:worker-2",
                        "ICEBERG:OSS:S3:INDEPENDENT_TARGET_V2:worker-source"));
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        signer.update(role.canonicalPayload());
        var proof = Map.of("acceptance", role, "signature", Base64.getEncoder().encodeToString(signer.sign()),
                "report", report.toString());
        var path = Files.write(root.resolve("release.json"), JsonMapperFactory.create().writeValueAsBytes(
                Map.of("version", 1, "release", release, "workerArtifact", worker.toString(),
                        "nativeLibrary", library.toString(), "registeredWorkerInventory", inventory.toString(),
                        "proofs", List.of(proof))));
        var verified = WorkerDatasetReleaseDeployment.verify(key, path, coordinator, worker);
        assertThat(verified.typedOssTargetEnrollment("worker-1").orElseThrow().sourceProviders())
                .containsExactly("iceberg");
        assertThat(verified.typedOssTargetEnrollment("worker-2").orElseThrow().sourceProviders())
                .containsExactly("lance");
        assertThat(verified.typedOssTargetEnrollment("worker-3")).isEmpty();
        var source = verified.typedOssTargetEnrollment("worker-source").orElseThrow();
        assertThat(source.icebergOssSource()).isTrue();
        assertThat(source.sourceProviders()).isEmpty();
        assertThat(verified.typedOssTargetEnrollment("worker-1").orElseThrow().icebergOssSource()).isFalse();
        Files.writeString(worker, "different actual packaged Worker bytes");
        assertThatThrownBy(() -> WorkerDatasetReleaseDeployment.verify(key, path, coordinator, worker))
                .isInstanceOf(java.security.GeneralSecurityException.class);
    }

    private static String digest(Path path) throws java.io.IOException {
        return Sha256Digests.sha256Hex(Files.readAllBytes(path));
    }
    @Test
    void standaloneGeneratedSourceArgumentsDoNotActivateUnrelatedDatasetRole(@TempDir Path root) throws Exception {
        var args = new String[]{"--iceberg-oss-generated-source-trust-key", root.resolve("key").toString(),
                "--iceberg-oss-generated-source-release", root.resolve("manifest").toString(),
                "--iceberg-oss-generated-source-coordinator-artifact", root.resolve("coordinator").toString(),
                "--iceberg-oss-generated-source-local-root", root.resolve("artifacts").toString()};
        var roles = WorkerDatasetReleaseDeployment.loadForStartup(args,
                () -> { throw new AssertionError("Unrelated Dataset startup cannot prepare this role"); });
        assertThat(roles.typedMaterialized()).isEmpty();
        assertThat(roles.lanceSelected()).isEmpty();
        assertThatThrownBy(() -> WorkerDatasetReleaseDeployment.loadForStartup(
                new String[]{"--dataset-coordinator-artifact", root.resolve("coordinator").toString()}, () -> {}))
                .isInstanceOf(IllegalArgumentException.class);
    }

}
