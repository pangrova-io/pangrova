package org.pangrova.server.worker.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.security.audit.LoggingAuditEventWriter;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;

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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Independent read-only evidence reaches the real existing mTLS Worker composition, using test evidence only. */
class TrustedRealtimeHistoryStartupTest {
    @Test
    void verifiedHistoryAcceptanceUsesOriginalRoleAndOwners(@TempDir Path root) throws Exception {
        var verified = signedFixture(root, TrustedReleaseRole.REALTIME_HISTORY_READ, "S3");
        var qualification = PangrovaWorkerMain.realtimeHistoryQualification(verified);
        assertThat(qualification.acceptanceEvidenceSha256()).isEqualTo(verified.acceptance().acceptanceSha256());
        assertThat(qualification.nativeInventorySha256()).isEqualTo(
                verified.observedArtifacts().inventorySha256());
        verifyComposition(root, Optional.of(verified), Optional.empty());
    }

    @Test
    void separatelyVerifiedReadRolesUseTheSameWorkerArtifact(@TempDir Path root) throws Exception {
        var history = signedFixture(root, TrustedReleaseRole.REALTIME_HISTORY_READ, "S3");
        var oss = signedFixture(root, TrustedReleaseRole.OSS_RETAINED_BLOB_READ,
                "LANCE:OSS:RETAINED_BLOB_V1:worker-1");
        var ossQualification = PangrovaWorkerMain.ossBlobReadQualification(oss);
        assertThat(ossQualification.acceptanceEvidenceSha256()).isEqualTo(oss.acceptance().acceptanceSha256());
        assertThat(ossQualification.nativeInventorySha256()).isEqualTo(oss.observedArtifacts().inventorySha256());
        verifyComposition(root, Optional.of(history), Optional.of(oss));
    }

    @Test
    void selectedOssStartupRequiresItsOwnVerifiedRole(@TempDir Path root) throws Exception {
        String cohort = "LANCE:OSS:SELECTED_PARTITION_V1:" + "a".repeat(64);
        var selected = signedFixture(root, TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ, cohort);
        var blob = signedFixture(root, TrustedReleaseRole.OSS_RETAINED_BLOB_READ,
                "LANCE:OSS:RETAINED_BLOB_V1:worker-1");
        var qualification = PangrovaWorkerMain.lanceOssSelectedPartitionProof(selected);
        assertThat(qualification.cohorts()).containsExactly(cohort);
        assertThat(qualification.acceptanceSha256()).isEqualTo(selected.acceptance().acceptanceSha256());
        assertThat(qualification.nativeInventorySha256()).isEqualTo(selected.observedArtifacts().inventorySha256());
        assertThatThrownBy(() -> PangrovaWorkerMain.lanceOssSelectedPartitionProof(blob))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("independent Lance OSS selected");
        verifyComposition(root, Optional.empty(), Optional.of(blob), Optional.of(selected));
    }

    @Test
    void retainedBlobRoleCannotEnrollAnotherWorker(@TempDir Path root) throws Exception {
        signedFixture(root, TrustedReleaseRole.OSS_RETAINED_BLOB_READ, "LANCE:OSS:RETAINED_BLOB_V1:other", true);
        var roles = WorkerDatasetReleaseDeployment.verify(root.resolve("dataset.der"), root.resolve("dataset.json"),
                root.resolve("coordinator"), root.resolve("worker"));
        assertThat(roles.lanceSelected()).isEmpty();
        assertThat(roles.paimonLogical()).isEmpty();
        assertThat(roles.retainedBlob()).isPresent();
        assertThatThrownBy(() -> verifyComposition(root, Optional.empty(), roles.retainedBlob()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("another Worker");
    }

    @Test
    void standaloneDatasetDeploymentBindsTheRunningWorkerArtifact(@TempDir Path root) throws Exception {
        String cohort = "LANCE:OSS:SELECTED_PARTITION_V1:" + "b".repeat(64);
        var expected = signedFixture(root, TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ, cohort, true);
        Path key = root.resolve("dataset.der");
        Path manifest = root.resolve("dataset.json");
        Path coordinator = root.resolve("coordinator");
        Path worker = root.resolve("worker");

        var defaults = WorkerDatasetReleaseDeployment.load(new String[0]);
        assertThat(defaults.lanceSelected()).isEmpty();
        assertThat(defaults.paimonLogical()).isEmpty();
        assertThat(defaults.retainedBlob()).isEmpty();
        assertThatThrownBy(() -> WorkerDatasetReleaseDeployment.load(new String[]{"--dataset-release",
                manifest.toString()})).isInstanceOf(IllegalArgumentException.class);
        var roles = WorkerDatasetReleaseDeployment.verify(key, manifest, coordinator, worker);
        assertThat(roles.paimonLogical()).isEmpty();
        var role = roles.lanceSelected().orElseThrow();
        assertThat(role.acceptance()).isEqualTo(expected.acceptance());
        assertThatThrownBy(() -> WorkerDatasetReleaseDeployment.verify(key, manifest, coordinator, coordinator))
                .isInstanceOf(java.security.GeneralSecurityException.class);
        verifyComposition(root, Optional.empty(), Optional.empty(), Optional.of(role));
    }

    private static void verifyComposition(Path root, Optional<TrustedReleaseEvidence.VerifiedRole> history,
            Optional<TrustedReleaseEvidence.VerifiedRole> oss) throws Exception {
        verifyComposition(root, history, oss, Optional.empty());
    }

    private static void verifyComposition(Path root, Optional<TrustedReleaseEvidence.VerifiedRole> history,
            Optional<TrustedReleaseEvidence.VerifiedRole> oss,
            Optional<TrustedReleaseEvidence.VerifiedRole> selected) throws Exception {
        Path plugins = Files.createDirectory(root.resolve("plugins"));
        try (var ca = new TestTlsAuthority(root)) {
            var identity = ca.issue("worker", "worker.example.test", false);
            var configuration = PangrovaConfiguration.fromYaml(Map.of(
                    "worker.coordinator-url", "https://coordinator.example.test",
                    "worker.internal-auth-secret", "fixture-internal-secret-for-catalog-control",
                    "connector.plugin-directory", plugins.toString(),
                    "worker.transport.tls.enabled", "true",
                    "worker.transport.tls.certificate-chain-path", identity.certificateChain().toString(),
                    "worker.transport.tls.private-key-path", identity.privateKey().toString(),
                    "worker.transport.tls.root-ca-path", ca.root().toString(),
                    "worker.transport.tls.identity", "worker.example.test",
                    "worker.task.file-custody.coordinator-tls-port", "18443"));
            var bootstrap = new WorkerBootstrap(PangrovaWorkerMain.buildBootstrapConfig(configuration),
                    new LoggingAuditEventWriter());
            try {
                PangrovaWorkerMain.installConfiguredRoles(configuration, bootstrap, Optional.empty(),
                        Optional.empty(), history, oss, TrustedOfficialIndexWorkerRelease.unavailable(),
                        Optional.empty(), Optional.empty(), selected);
                assertThat(bootstrap.catalogResourceResolver()).isInstanceOf(WorkerCatalogRuntime.class);
            } finally {
                bootstrap.shutdown();
            }
            assertThat(bootstrap.catalogResourceResolver()).isNull();
        }
    }

    private static TrustedReleaseEvidence.VerifiedRole signedFixture(Path root,
            TrustedReleaseRole role, String provider) throws Exception {
        return signedFixture(root, role, provider, false);
    }

    private static TrustedReleaseEvidence.VerifiedRole signedFixture(Path root,
            TrustedReleaseRole role, String provider, boolean writeDeployment) throws Exception {
        var release = new TrustedReleaseEvidence.Release("c".repeat(40), "candidate-fixture",
                "linux-x86_64", "3", "1");
        Path coordinator = Files.writeString(root.resolve("coordinator"), "fixture coordinator role");
        Path worker = Files.writeString(root.resolve("worker"), "fixture worker role");
        Path nativeArtifact = Files.writeString(root.resolve("native"), "fixture native artifact");
        Path inventory = Files.writeString(root.resolve("inventory"), "fixture registered inventory");
        Path report = Files.writeString(root.resolve(role.name()), "fixture independent " + provider + " read");
        var identities = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(nativeArtifact), digest(inventory));
        var accepted = new TrustedReleaseEvidence.Acceptance(role,
                release, identities, "fixture-" + role.name(), digest(report), Set.of(provider));
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signature = Signature.getInstance("Ed25519");
        signature.initSign(keys.getPrivate());
        signature.update(accepted.canonicalPayload());
        byte[] detached = signature.sign();
        if (writeDeployment) {
            Files.write(root.resolve("dataset.der"), keys.getPublic().getEncoded());
            var proof = Map.of("acceptance", accepted, "signature", java.util.Base64.getEncoder().encodeToString(
                    detached), "report", report.toString());
            var bundle = Map.of("version", 1, "release", release, "workerArtifact", worker.toString(),
                    "nativeLibrary", nativeArtifact.toString(), "registeredWorkerInventory", inventory.toString(),
                    "proofs", java.util.List.of(proof));
            Files.write(root.resolve("dataset.json"),
                    org.pangrova.common.json.JsonMapperFactory.create().writeValueAsBytes(bundle));
        }
        return TrustedReleaseEvidence.verify(keys.getPublic(), accepted, detached,
                new TrustedReleaseEvidence.Observation(release, coordinator, worker, nativeArtifact,
                        inventory, report));
    }

    private static String digest(Path fixture) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(fixture)));
    }
}
