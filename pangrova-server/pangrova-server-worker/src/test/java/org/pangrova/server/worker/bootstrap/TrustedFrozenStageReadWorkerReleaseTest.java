package org.pangrova.server.worker.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.server.worker.embedding.EmbeddedWorker;
import org.pangrova.worker.bootstrap.ownership.WorkerFrozenStageReadDeployment;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrustedFrozenStageReadWorkerReleaseTest {
    @Test
    void exactPreparationAndReadMustQualifyTheSameWorkerInstallationWithoutOpeningStorage(@TempDir Path root)
            throws Exception {
        var scope = "a".repeat(64);
        var release = new TrustedReleaseEvidence.Release(
                "e".repeat(40), "frozen-stage-worker", "linux-x86_64", "7", "1");
        var coordinator = Files.writeString(root.resolve("coordinator.jar"), "coordinator");
        var worker = Files.writeString(root.resolve("worker.jar"), "worker");
        var nativeArtifact = Files.writeString(root.resolve("native.so"), "native");
        var inventory = Files.writeString(root.resolve("inventory.bin"), "registered-inventory");
        var preparationReport = Files.writeString(root.resolve("preparation.json"), "independent preparation");
        var readReport = Files.writeString(root.resolve("read.json"), "independent read");
        var kit = new SigningFixture(release, coordinator, worker, nativeArtifact, inventory);
        var preparation = kit.sign(TrustedReleaseRole.FILE_EXACT_STAGE_PREPARATION, scope, preparationReport);
        var read = kit.sign(TrustedReleaseRole.FILE_FROZEN_STAGE_READ, "FILE:FROZEN_READ_V1:" + scope, readReport);
        WorkerFrozenStageReadDeployment.Factory factory = (ignored, backend) -> {
            throw new AssertionError("Evidence assembly cannot open the Worker provider");
        };
        var selected = new TrustedFrozenStageReadWorkerRelease.Enrollment(preparation, read, factory, 1);
        assertThat(selected.preparation()).isSameAs(preparation);
        assertThat(selected.read()).isSameAs(read);
        assertThatThrownBy(() -> EmbeddedWorker.startQualifiedRelease(PangrovaConfiguration.fromYaml(Map.of()),
                0, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                TrustedOfficialIndexWorkerRelease.unavailable(), Optional.empty(), Optional.empty(),
                Optional.of(selected))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("original preparation role");
        assertThatThrownBy(() -> new TrustedFrozenStageReadWorkerRelease.Enrollment(preparation, read, factory, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TrustedFrozenStageReadWorkerRelease.Enrollment(read, preparation, factory, 1))
                .isInstanceOf(IllegalArgumentException.class);
        var otherScope = kit.sign(TrustedReleaseRole.FILE_FROZEN_STAGE_READ,
                "FILE:FROZEN_READ_V1:" + "b".repeat(64), readReport);
        assertThatThrownBy(() -> new TrustedFrozenStageReadWorkerRelease.Enrollment(
                preparation, otherScope, factory, 1))
                .isInstanceOf(IllegalArgumentException.class);
        var sameReport = kit.sign(TrustedReleaseRole.FILE_FROZEN_STAGE_READ,
                "FILE:FROZEN_READ_V1:" + scope, preparationReport);
        assertThatThrownBy(() -> new TrustedFrozenStageReadWorkerRelease.Enrollment(
                preparation, sameReport, factory, 1)).isInstanceOf(IllegalArgumentException.class);
        var otherWorker = Files.writeString(root.resolve("other-worker.jar"), "different worker");
        var different = new SigningFixture(release, coordinator, otherWorker, nativeArtifact, inventory)
                .sign(TrustedReleaseRole.FILE_FROZEN_STAGE_READ, "FILE:FROZEN_READ_V1:" + scope, readReport);
        assertThatThrownBy(() -> new TrustedFrozenStageReadWorkerRelease.Enrollment(preparation, different, factory, 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private record SigningFixture(TrustedReleaseEvidence.Release release, Path coordinator, Path worker,
            Path nativeArtifact, Path inventory) {
        TrustedReleaseEvidence.VerifiedRole sign(TrustedReleaseRole role, String cohort, Path report) throws Exception {
            var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                    digest(nativeArtifact), digest(inventory));
            var acceptance = new TrustedReleaseEvidence.Acceptance(role, release, artifacts, role.name(),
                    digest(report), Set.of(cohort));
            var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            var signer = Signature.getInstance("Ed25519");
            signer.initSign(keys.getPrivate());
            signer.update(acceptance.canonicalPayload());
            return TrustedReleaseEvidence.verify(keys.getPublic(), acceptance, signer.sign(),
                    new TrustedReleaseEvidence.Observation(release, coordinator, worker, nativeArtifact,
                            inventory, report));
        }
    }

    private static String digest(Path file) throws Exception {
        return Sha256Digests.sha256Hex(Files.readAllBytes(file));
    }
}
