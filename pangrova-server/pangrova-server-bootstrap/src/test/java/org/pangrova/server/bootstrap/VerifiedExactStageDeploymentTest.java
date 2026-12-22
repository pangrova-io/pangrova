package org.pangrova.server.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VerifiedExactStageDeploymentTest {
    private static final TrustedReleaseRole PREPARE = TrustedReleaseRole.FILE_EXACT_STAGE_PREPARATION;
    private static final TrustedReleaseRole READ = TrustedReleaseRole.FILE_FROZEN_STAGE_READ;
    private static final TrustedReleaseRole CHILD = TrustedReleaseRole.FILE_FROZEN_NATIVE_CHILD;
    private static final String BACKEND = "a".repeat(64);
    private static final String TARGET = "b".repeat(64);

    @Test
    void verifiesTheSameObservedPackageAndEachIndependentStageRole(@TempDir Path root) throws Exception {
        var fixture = Fixture.create(root);
        var prepare = fixture.proof(PREPARE, BACKEND, "prepare-report");
        var read = fixture.proof(READ, "FILE:FROZEN_READ_V1:" + BACKEND, "read-report");
        var child = fixture.proof(CHILD, "FILE:FROZEN_NATIVE_CHILD_V1:" + TARGET, "child-report");
        var worker = fixture.manifest(prepare, read);
        var coordinator = fixture.manifest(prepare, read, child);

        assertThat(fixture.verify(worker, Optional.of(fixture.worker()))).containsOnlyKeys(PREPARE, READ);
        var release = fixture.verify(coordinator, Optional.empty());
        assertThat(release).containsOnlyKeys(PREPARE, READ, CHILD);
        assertThat(release.get(CHILD).frozenNativeChildScopeSha256()).isEqualTo(TARGET);
        assertThatThrownBy(() -> fixture.verify(worker, Optional.empty()))
                .isInstanceOf(GeneralSecurityException.class).hasMessageContaining("Missing independent");
        assertThatThrownBy(() -> fixture.verify(coordinator, Optional.of(fixture.worker())))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("proof count");
        var wrongWorkerRoles = fixture.manifest(prepare, child);
        assertThatThrownBy(() -> fixture.verify(wrongWorkerRoles, Optional.of(fixture.worker())))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Unexpected");
        Files.writeString(fixture.inventory(), "replacement fixture inventory");
        assertThatThrownBy(() -> fixture.verify(worker, Optional.of(fixture.worker())))
                .isInstanceOf(GeneralSecurityException.class).hasMessageContaining("observed evidence");
    }

    @Test
    void requiresSeparateReportsAndTheSameStorageScope(@TempDir Path root) throws Exception {
        var fixture = Fixture.create(root);
        var prepare = fixture.proof(PREPARE, BACKEND, "prepare-report");
        var reused = fixture.manifest(prepare, fixture.proof(READ, "FILE:FROZEN_READ_V1:" + BACKEND,
                "prepare-report"));
        var differentScope = fixture.manifest(prepare, fixture.proof(READ, "FILE:FROZEN_READ_V1:" + TARGET,
                "read-report"));
        for (var manifest : List.of(reused, differentScope)) {
            assertThatThrownBy(() -> fixture.verify(manifest, Optional.of(fixture.worker())))
                    .isInstanceOf(GeneralSecurityException.class).hasMessageContaining("independent reports");
        }
    }

    private record Proof(TrustedReleaseEvidence.Acceptance acceptance, String signature, String report) {}

    private record Fixture(Path root, Path coordinator, Path worker, Path nativeLibrary, Path inventory,
            Path key, KeyPair signer, TrustedReleaseEvidence.Release release, TrustedReleaseEvidence.Artifacts hashes) {
        static Fixture create(Path root) throws Exception {
            Path coordinator = Files.writeString(root.resolve("coordinator.jar"), "fixture coordinator");
            Path worker = Files.writeString(root.resolve("worker.jar"), "fixture worker");
            Path nativeLibrary = Files.writeString(root.resolve("libnative.so"), "fixture native");
            Path inventory = Files.writeString(root.resolve("inventory"), "fixture inventory");
            var signer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            var key = Files.write(root.resolve("trust-key"), signer.getPublic().getEncoded());
            var release = new TrustedReleaseEvidence.Release("c".repeat(40), "exact-stage-fixture",
                    "linux-x86_64", "1", "1");
            var hashes = new TrustedReleaseEvidence.Artifacts(hash(coordinator), hash(worker),
                    hash(nativeLibrary), hash(inventory));
            return new Fixture(root, coordinator, worker, nativeLibrary, inventory, key, signer, release, hashes);
        }

        Proof proof(TrustedReleaseRole role, String cohort, String reportName) throws Exception {
            var report = Files.writeString(root.resolve(reportName), reportName);
            var acceptance = new TrustedReleaseEvidence.Acceptance(role, release, hashes, reportName, hash(report),
                    Set.of(cohort));
            var detached = Signature.getInstance("Ed25519");
            detached.initSign(signer.getPrivate());
            detached.update(acceptance.canonicalPayload());
            return new Proof(acceptance, Base64.getEncoder().encodeToString(detached.sign()), report.toString());
        }

        Path manifest(Proof... roles) throws Exception {
            var path = Files.createTempFile(root, "deployment-", ".json");
            JsonMapperFactory.shared().writeValue(path.toFile(), Map.of("version", 1, "release", release,
                    "workerArtifact", worker.toString(), "nativeLibrary", nativeLibrary.toString(),
                    "registeredWorkerInventory", inventory.toString(), "proofs", List.of(roles)));
            return path;
        }

        Map<TrustedReleaseRole, TrustedReleaseEvidence.VerifiedRole> verify(Path manifest, Optional<Path> workerPath)
                throws Exception {
            return VerifiedRoleDeployment.verifiedExactStage(key, manifest, coordinator, workerPath);
        }
    }

    private static String hash(Path path) throws Exception {
        return Sha256Digests.sha256Hex(Files.readAllBytes(path));
    }
}
