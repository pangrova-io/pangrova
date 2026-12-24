package org.pangrova.server.coordinator.bootstrap;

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
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests signature and exact installed artifact binding using explicitly synthetic positive evidence. */
class TrustedTypedMaterializedDatasetReleaseTest {
    @Test
    void independentlySignedPhysicalTypedShuffleTokenCannotBeSubstituted(@TempDir Path root) throws Exception {
        var release = new TrustedReleaseEvidence.Release("f".repeat(40), "typed-shuffle-fixture",
                "linux-x86_64", "49", "1");
        var coordinator = Files.writeString(root.resolve("coordinator"), "fixture coordinator");
        var worker = Files.writeString(root.resolve("worker"), "fixture worker");
        var library = Files.writeString(root.resolve("native"), "fixture native");
        var inventory = Files.writeString(root.resolve("inventory"), "fixture inventory");
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(library), digest(inventory));
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var key = Files.write(root.resolve("key.der"), keys.getPublic().getEncoded());
        var report = Files.writeString(root.resolve("report"), "fixture only: physical typed Shuffle");
        var role = TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED;
        var accepted = new TrustedReleaseEvidence.Acceptance(role, release, artifacts,
                "shuffle", digest(report), Set.of(TrustedReleaseEvidence.PHYSICAL_TYPED_SHUFFLE_COHORT));
        var sign = Signature.getInstance("Ed25519");
        sign.initSign(keys.getPrivate());
        sign.update(accepted.canonicalPayload());
        var path = Files.write(root.resolve("release.json"), JsonMapperFactory.create().writeValueAsBytes(Map.of(
                "version", 1, "release", release, "workerArtifact", worker.toString(),
                "nativeLibrary", library.toString(), "registeredWorkerInventory", inventory.toString(),
                "proofs", List.of(Map.of("acceptance", accepted,
                        "signature", Base64.getEncoder().encodeToString(sign.sign()), "report", report.toString())))));
        var deployment = DatasetReleaseDeployment.verify(key, path, coordinator);
        assertThat(deployment.typedMaterialized()).isPresent();
        assertThat(deployment.policy(Optional.empty())).isPresent();
        assertThat(deployment.publicMaterialized()).isEmpty();
        assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(role, release, artifacts,
                "shuffle", digest(report), Set.of("ICEBERG:LANCE"))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void independentlySignedTypedMaterializedRoleLoadsWithoutBorrowingScalarOrSnapshotProof(@TempDir Path root)
            throws Exception {
        var release = new TrustedReleaseEvidence.Release("f".repeat(40), "typed-fixture",
                "linux-x86_64", "9", "1");
        var coordinator = Files.writeString(root.resolve("coordinator"), "fixture coordinator");
        var worker = Files.writeString(root.resolve("worker"), "fixture worker");
        var library = Files.writeString(root.resolve("native"), "fixture native");
        var inventory = Files.writeString(root.resolve("inventory"), "fixture inventory");
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(library), digest(inventory));
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var key = Files.write(root.resolve("key.der"), keys.getPublic().getEncoded());
        var typed = TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED;
        var ordinary = TrustedReleaseRole.DATASET_SINGLETON_TERMINAL_EXPORT;
        Path manifest = null;
        for (var role : List.of(typed, ordinary)) {
            var report = Files.writeString(root.resolve(role.name()), "fixture positive " + role.name());
            var accepted = new TrustedReleaseEvidence.Acceptance(role, release, artifacts,
                    "fixture-" + role.name(), digest(report), Set.of("ICEBERG"));
            var sign = Signature.getInstance("Ed25519");
            sign.initSign(keys.getPrivate());
            sign.update(accepted.canonicalPayload());
            var proof = Map.of("acceptance", accepted, "signature", Base64.getEncoder().encodeToString(sign.sign()),
                    "report", report.toString());
            var path = Files.write(root.resolve(role.name() + ".json"), JsonMapperFactory.create().writeValueAsBytes(
                    Map.of("version", 1, "release", release, "workerArtifact", worker.toString(),
                            "nativeLibrary", library.toString(), "registeredWorkerInventory", inventory.toString(),
                            "proofs", List.of(proof))));
            var datasets = DatasetReleaseDeployment.verify(key, path, coordinator);
            assertThat(datasets.typedMaterialized().isPresent()).isEqualTo(role == typed);
            assertThat(datasets.singletonTerminalExport().isPresent()).isEqualTo(role == ordinary);
            assertThat(datasets.publicMaterialized()).isEmpty();
            assertThat(datasets.physicalSingleton()).isEmpty();
            assertThat(datasets.policy(Optional.empty())).isPresent();
            if (role == typed) manifest = path;
        }
        assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(typed, release, artifacts, "typed",
                "a".repeat(64), Set.of("ICEBERG:LANCE"))).hasMessageContaining("canonical S3 singleton");
        var pair = "ICEBERG:S3:S3:INDEPENDENT_TARGET_V2";
        var pairedReport = Files.writeString(root.resolve("paired-report"), "independent target fixture");
        var pairedAcceptance = new TrustedReleaseEvidence.Acceptance(typed, release, artifacts,
                "paired-fixture", digest(pairedReport), Set.of(pair));
        var pairedSignature = Signature.getInstance("Ed25519");
        pairedSignature.initSign(keys.getPrivate());
        pairedSignature.update(pairedAcceptance.canonicalPayload());
        String signedPair = Base64.getEncoder().encodeToString(pairedSignature.sign());
        var pairedPath = Files.write(root.resolve("paired.json"), JsonMapperFactory.create().writeValueAsBytes(
                Map.of("version", 1, "release", release, "workerArtifact", worker.toString(),
                        "nativeLibrary", library.toString(), "registeredWorkerInventory", inventory.toString(),
                        "proofs", List.of(Map.of("acceptance", pairedAcceptance, "signature", signedPair,
                                "report", pairedReport.toString())))));
        assertThat(DatasetReleaseDeployment.verify(key, pairedPath, coordinator).policy(Optional.empty())).isPresent();
        var legacySubstitution = new TrustedReleaseEvidence.Acceptance(typed, release, artifacts,
                "paired-fixture", digest(pairedReport), Set.of("ICEBERG"));
        Files.write(pairedPath, JsonMapperFactory.create().writeValueAsBytes(
                Map.of("version", 1, "release", release, "workerArtifact", worker.toString(),
                        "nativeLibrary", library.toString(), "registeredWorkerInventory", inventory.toString(),
                        "proofs", List.of(Map.of("acceptance", legacySubstitution, "signature", signedPair,
                                "report", pairedReport.toString())))));
        assertThatThrownBy(() -> DatasetReleaseDeployment.verify(key, pairedPath, coordinator))
                .isInstanceOf(java.security.GeneralSecurityException.class);
        assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(typed, release, artifacts, "typed",
                "a".repeat(64), Set.of("ICEBERG:S3:OSS:INDEPENDENT_TARGET_V2")))
                .hasMessageContaining("storage-pair");
        assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(ordinary, release, artifacts, "ordinary",
                "a".repeat(64), Set.of(pair))).hasMessageContaining("canonical S3 singleton");
        var oss = new TrustedReleaseEvidence.Acceptance(typed, release, artifacts, "typed-oss",
                digest(pairedReport), Set.of("ICEBERG:S3:OSS:INDEPENDENT_TARGET_V2:worker-1"));
        var ossSignature = Signature.getInstance("Ed25519");
        ossSignature.initSign(keys.getPrivate());
        ossSignature.update(oss.canonicalPayload());
        Files.write(pairedPath, JsonMapperFactory.create().writeValueAsBytes(
                Map.of("version", 1, "release", release, "workerArtifact", worker.toString(),
                        "nativeLibrary", library.toString(), "registeredWorkerInventory", inventory.toString(),
                        "proofs", List.of(Map.of("acceptance", oss,
                                "signature", Base64.getEncoder().encodeToString(ossSignature.sign()),
                                "report", pairedReport.toString())))));
        assertThat(DatasetReleaseDeployment.verify(key, pairedPath, coordinator).policy(Optional.empty())).isPresent();
        var sourceRole = new TrustedReleaseEvidence.Acceptance(typed, release, artifacts, "typed-oss-source",
                digest(pairedReport), Set.of("ICEBERG:OSS:S3:INDEPENDENT_TARGET_V2:worker-1"));
        var sourceSignature = Signature.getInstance("Ed25519");
        sourceSignature.initSign(keys.getPrivate());
        sourceSignature.update(sourceRole.canonicalPayload());
        Files.write(pairedPath, JsonMapperFactory.create().writeValueAsBytes(
                Map.of("version", 1, "release", release, "workerArtifact", worker.toString(),
                        "nativeLibrary", library.toString(), "registeredWorkerInventory", inventory.toString(),
                        "proofs", List.of(Map.of("acceptance", sourceRole,
                                "signature", Base64.getEncoder().encodeToString(sourceSignature.sign()),
                                "report", pairedReport.toString())))));
        assertThat(DatasetReleaseDeployment.verify(key, pairedPath, coordinator).policy(Optional.empty())).isPresent();
        assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(typed, release, artifacts, "typed",
                "a".repeat(64), Set.of("PAIMON:OSS:S3:INDEPENDENT_TARGET_V2:worker-1")))
                .hasMessageContaining("storage-pair");
        Files.writeString(inventory, "changed registered Worker bytes");
        final Path signed = manifest;
        assertThatThrownBy(() -> DatasetReleaseDeployment.verify(key, signed, coordinator))
                .isInstanceOf(java.security.GeneralSecurityException.class);
    }

    private static String digest(Path path) throws java.io.IOException {
        return Sha256Digests.sha256Hex(Files.readAllBytes(path));
    }
}
