package org.pangrova.server.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergOssGeneratedSourceReleaseTest {
    @Test
    void actualSignedDeploymentIsRequiredOnBothPackagedRoles(@TempDir Path root) throws Exception {
        var release = new TrustedReleaseEvidence.Release("f".repeat(40), "oss-source",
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
        var role = TrustedReleaseRole.ICEBERG_OSS_GENERATED_SOURCE;
        var accepted = new TrustedReleaseEvidence.Acceptance(role, release, artifacts,
                "original", digest(report), Set.of("ICEBERG:OSS:LOCAL:GENERATED_SOURCE_V1:worker"));
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        signer.update(accepted.canonicalPayload());
        var proof = Map.of("acceptance", accepted, "signature", Base64.getEncoder().encodeToString(signer.sign()),
                "report", report.toString());
        var path = Files.write(root.resolve("release.json"), JsonMapperFactory.create().writeValueAsBytes(
                Map.of("version", 1, "release", release, "workerArtifact", worker.toString(),
                        "nativeLibrary", library.toString(), "registeredWorkerInventory", inventory.toString(),
                        "proofs", List.of(proof))));
        String[] args = {"--iceberg-oss-generated-source-trust-key", key.toString(),
                "--iceberg-oss-generated-source-release", path.toString(),
                "--iceberg-oss-generated-source-local-root", root.resolve("local-artifacts").toString()};
        var expected = VerifiedRoleDeployment.icebergOssGeneratedSource(args, coordinator, Optional.empty())
                .orElseThrow();
        var workerArgs = new java.util.ArrayList<>(List.of(args));
        workerArgs.addAll(List.of("--iceberg-oss-generated-source-coordinator-artifact", coordinator.toString()));
        assertThat(VerifiedRoleDeployment.icebergOssGeneratedSourceWorker(workerArgs.toArray(String[]::new), worker))
                .contains(expected);
        assertThatThrownBy(() -> VerifiedRoleDeployment.icebergOssGeneratedSourceWorker(args, worker))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(VerifiedRoleDeployment.icebergOssGeneratedSourceWorker(new String[0], worker)).isEmpty();
        String prior = "9".repeat(64);
        assertThat(expected.generationIdentity(prior, 2048)).isNotEqualTo(prior)
                .isEqualTo(expected.generationIdentity(prior, 2048))
                .isNotEqualTo(expected.generationIdentity(prior, 2049));
        var moved = new org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification("worker",
                digest(inventory), root.resolve("other-root").toString());
        assertThat(expected.generationIdentity(prior, 2048)).isNotEqualTo(moved.generationIdentity(prior, 2048));
        assertThat(org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification
                .admittedReadAllowance(128, 2048)).isEqualTo(2048);
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification
                .admittedReadAllowance(2049, 2048)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification
                .admittedReadAllowance(128, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification
                .admittedReadAllowance(128, (1L << 30) + 1)).isInstanceOf(IllegalArgumentException.class);
        assertThat(expected.matches("worker", Files.readAllBytes(inventory))).isTrue();
        assertThat(expected.stagingRoot("tenant", "generated-values-" + "a".repeat(64), "b".repeat(64)))
                .startsWith(root.resolve("local-artifacts").toString() + "/v2/tenants/");
        assertThatThrownBy(() -> new org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification("worker",
                digest(inventory), root.resolve("local-artifacts/../escape").toString()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(expected.matches("wrong-worker", Files.readAllBytes(inventory))).isFalse();
        assertThatThrownBy(() -> expected.requireInventory("worker", "0".repeat(64)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(VerifiedRoleDeployment.icebergOssGeneratedSource(new String[0], coordinator, Optional.empty()))
                .isEmpty();
        assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(role, release, artifacts,
                "original", digest(report), Set.of("PAIMON:OSS:LOCAL:GENERATED_SOURCE_V1:worker")))
                .isInstanceOf(IllegalArgumentException.class);
        Files.writeString(inventory, "different actually loaded inventory");
        assertThatThrownBy(() -> VerifiedRoleDeployment.icebergOssGeneratedSourceWorker(
                workerArgs.toArray(String[]::new), worker))
                .isInstanceOf(java.security.GeneralSecurityException.class);
    }

    private static String digest(Path path) throws java.io.IOException {
        return Sha256Digests.sha256Hex(Files.readAllBytes(path));
    }
}
